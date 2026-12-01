use crate::error::{ProtocolError, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DirectionState {
    Open,
    FinQueued { final_size: u64 },
    FinSent { final_size: u64 },
    Finished { final_size: u64 },
    Reset { code: u64, final_size: u64 },
}

impl DirectionState {
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Finished { .. } | Self::Reset { .. })
    }

    pub fn final_size(&self) -> Option<u64> {
        match self {
            Self::Open => None,
            Self::FinQueued { final_size }
            | Self::FinSent { final_size }
            | Self::Finished { final_size }
            | Self::Reset { final_size, .. } => Some(*final_size),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamLifecycle {
    pub send: DirectionState,
    pub receive: DirectionState,
}

impl Default for StreamLifecycle {
    fn default() -> Self {
        Self {
            send: DirectionState::Open,
            receive: DirectionState::Open,
        }
    }
}

impl StreamLifecycle {
    pub fn queue_fin(&mut self, final_size: u64) -> Result<()> {
        match self.send.clone() {
            DirectionState::Open => {
                self.send = DirectionState::FinQueued { final_size };
                Ok(())
            }
            DirectionState::FinQueued { final_size: old }
            | DirectionState::FinSent { final_size: old }
            | DirectionState::Finished { final_size: old }
                if old == final_size => Ok(()),
            DirectionState::Reset { .. } => Err(ProtocolError::InvalidTransition {
                object: "send stream",
                detail: "cannot queue FIN after reset".into(),
            }),
            state => Err(ProtocolError::FinalSizeChanged {
                previous: state.final_size().unwrap_or(0),
                received: final_size,
            }),
        }
    }

    pub fn mark_fin_sent(&mut self) -> Result<()> {
        match self.send.clone() {
            DirectionState::FinQueued { final_size } => {
                self.send = DirectionState::FinSent { final_size };
                Ok(())
            }
            DirectionState::FinSent { .. } | DirectionState::Finished { .. } => Ok(()),
            _ => Err(ProtocolError::InvalidTransition {
                object: "send stream",
                detail: "FIN was not queued".into(),
            }),
        }
    }

    pub fn mark_fin_acked(&mut self) -> Result<()> {
        match self.send.clone() {
            DirectionState::FinSent { final_size } => {
                self.send = DirectionState::Finished { final_size };
                Ok(())
            }
            DirectionState::Finished { .. } => Ok(()),
            _ => Err(ProtocolError::InvalidTransition {
                object: "send stream",
                detail: "FIN cannot be acknowledged before it is sent".into(),
            }),
        }
    }

    pub fn reset_send(&mut self, code: u64, final_size: u64) -> Result<()> {
        if let Some(previous) = self.send.final_size() {
            if previous != final_size {
                return Err(ProtocolError::FinalSizeChanged {
                    previous,
                    received: final_size,
                });
            }
        }
        self.send = DirectionState::Reset { code, final_size };
        Ok(())
    }

    pub fn receive_fin(&mut self, final_size: u64, delivered: bool) -> Result<()> {
        if let Some(previous) = self.receive.final_size() {
            if previous != final_size {
                return Err(ProtocolError::FinalSizeChanged {
                    previous,
                    received: final_size,
                });
            }
        }
        self.receive = if delivered {
            DirectionState::Finished { final_size }
        } else {
            DirectionState::FinSent { final_size }
        };
        Ok(())
    }

    pub fn mark_receive_delivered(&mut self, delivered_offset: u64) -> Result<()> {
        match self.receive.clone() {
            DirectionState::FinSent { final_size } if delivered_offset == final_size => {
                self.receive = DirectionState::Finished { final_size };
                Ok(())
            }
            DirectionState::Finished { .. } | DirectionState::Reset { .. } => Ok(()),
            DirectionState::Open | DirectionState::FinSent { .. }
                if self
                    .receive
                    .final_size()
                    .map(|final_size| delivered_offset < final_size)
                    .unwrap_or(true) => Ok(()),
            _ => Err(ProtocolError::InvalidTransition {
                object: "receive stream",
                detail: format!("delivered offset {delivered_offset} passed final size"),
            }),
        }
    }

    pub fn reset_receive(&mut self, code: u64, final_size: u64) -> Result<()> {
        if let Some(previous) = self.receive.final_size() {
            if previous != final_size {
                return Err(ProtocolError::FinalSizeChanged {
                    previous,
                    received: final_size,
                });
            }
        }
        self.receive = DirectionState::Reset { code, final_size };
        Ok(())
    }

    pub fn reclaimable(&self) -> bool {
        self.send.terminal() && self.receive.terminal()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_fin_does_not_close_receive_direction() {
        let mut state = StreamLifecycle::default();
        state.queue_fin(4).unwrap();
        state.mark_fin_sent().unwrap();
        state.mark_fin_acked().unwrap();
        assert!(state.send.terminal());
        assert_eq!(state.receive, DirectionState::Open);
        assert!(!state.reclaimable());
    }

    #[test]
    fn final_size_is_immutable() {
        let mut state = StreamLifecycle::default();
        state.receive_fin(10, false).unwrap();
        assert!(matches!(
            state.receive_fin(11, false),
            Err(ProtocolError::FinalSizeChanged { .. })
        ));
    }
}

