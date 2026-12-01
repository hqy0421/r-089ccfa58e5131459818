use crate::error::{ProtocolError, Result};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CreditUpdate {
    pub connection_maximum: Option<u64>,
    pub stream_maximum: Option<(u64, u64)>,
}

/// Receiver credit tracks unique accepted bytes separately from application
/// consumption. Duplicate frames do not consume or release credit.
#[derive(Clone, Debug)]
pub struct ReceiveCredit {
    connection_window: u64,
    stream_window: u64,
    connection_maximum: u64,
    connection_unique: u64,
    connection_consumed: u64,
    streams: BTreeMap<u64, StreamReceiveCredit>,
}

#[derive(Clone, Debug)]
struct StreamReceiveCredit {
    maximum: u64,
    highest_offset: u64,
    consumed: u64,
}

impl ReceiveCredit {
    pub fn new(connection_window: u64, stream_window: u64) -> Self {
        Self {
            connection_window,
            stream_window,
            connection_maximum: connection_window,
            connection_unique: 0,
            connection_consumed: 0,
            streams: BTreeMap::new(),
        }
    }

    fn stream_mut(&mut self, stream_id: u64) -> &mut StreamReceiveCredit {
        self.streams.entry(stream_id).or_insert(StreamReceiveCredit {
            maximum: self.stream_window,
            highest_offset: 0,
            consumed: 0,
        })
    }

    pub fn authorize(
        &mut self,
        stream_id: u64,
        frame_end: u64,
        unique_bytes: u64,
    ) -> Result<()> {
        let stream_maximum = self.stream_mut(stream_id).maximum;
        if frame_end > stream_maximum {
            return Err(ProtocolError::FlowControl {
                scope: "stream receive",
                attempted: frame_end,
                limit: stream_maximum,
            });
        }
        let attempted = self
            .connection_unique
            .checked_add(unique_bytes)
            .ok_or(ProtocolError::FlowControl {
                scope: "connection receive",
                attempted: u64::MAX,
                limit: self.connection_maximum,
            })?;
        if attempted > self.connection_maximum {
            return Err(ProtocolError::FlowControl {
                scope: "connection receive",
                attempted,
                limit: self.connection_maximum,
            });
        }
        self.connection_unique = attempted;
        let stream = self.stream_mut(stream_id);
        stream.highest_offset = stream.highest_offset.max(frame_end);
        Ok(())
    }

    pub fn on_consumed(&mut self, stream_id: u64, bytes: u64) -> Result<CreditUpdate> {
        let new_connection_consumed = self
            .connection_consumed
            .checked_add(bytes)
            .ok_or_else(|| ProtocolError::InvalidTransition {
                object: "receive credit",
                detail: "connection consumption overflow".into(),
            })?;
        if new_connection_consumed > self.connection_unique {
            return Err(ProtocolError::InvalidTransition {
                object: "receive credit",
                detail: format!(
                    "consumed {new_connection_consumed} but accepted only {}",
                    self.connection_unique
                ),
            });
        }
        let (old_stream_consumed, stream_highest, old_stream_maximum) = self
            .streams
            .get(&stream_id)
            .map(|stream| (stream.consumed, stream.highest_offset, stream.maximum))
            .unwrap_or((0, 0, self.stream_window));
        let new_stream_consumed = old_stream_consumed.checked_add(bytes).ok_or_else(|| {
            ProtocolError::InvalidTransition {
                object: "receive credit",
                detail: "stream consumption overflow".into(),
            }
        })?;
        if new_stream_consumed > stream_highest {
            return Err(ProtocolError::InvalidTransition {
                object: "receive credit",
                detail: format!(
                    "stream {stream_id} consumed {new_stream_consumed} past accepted {stream_highest}"
                ),
            });
        }

        // Both levels have passed validation; commit them as one operation.
        self.connection_consumed = new_connection_consumed;
        let desired_connection = new_connection_consumed + self.connection_window;
        let connection_maximum = if desired_connection > self.connection_maximum {
            self.connection_maximum = desired_connection;
            Some(desired_connection)
        } else {
            None
        };
        let stream_window = self.stream_window;
        let stream_maximum = {
            let stream = self.stream_mut(stream_id);
            stream.consumed = new_stream_consumed;
            let desired_stream = new_stream_consumed + stream_window;
            if desired_stream > old_stream_maximum {
                stream.maximum = desired_stream;
                Some((stream_id, desired_stream))
            } else {
                None
            }
        };
        Ok(CreditUpdate {
            connection_maximum,
            stream_maximum,
        })
    }

    pub fn maximums(&self, stream_id: u64) -> (u64, u64) {
        (
            self.connection_maximum,
            self.streams
                .get(&stream_id)
                .map(|stream| stream.maximum)
                .unwrap_or(self.stream_window),
        )
    }

    pub fn unique_bytes(&self) -> u64 {
        self.connection_unique
    }

    pub fn consumed_bytes(&self) -> u64 {
        self.connection_consumed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicates_do_not_consume_connection_credit() {
        let mut credit = ReceiveCredit::new(10, 10);
        credit.authorize(1, 8, 8).unwrap();
        credit.authorize(1, 8, 0).unwrap();
        assert_eq!(credit.unique_bytes(), 8);
    }

    #[test]
    fn consumption_advances_absolute_limits() {
        let mut credit = ReceiveCredit::new(10, 5);
        credit.authorize(1, 5, 5).unwrap();
        let update = credit.on_consumed(1, 5).unwrap();
        assert_eq!(update.connection_maximum, Some(15));
        assert_eq!(update.stream_maximum, Some((1, 10)));
    }
}
