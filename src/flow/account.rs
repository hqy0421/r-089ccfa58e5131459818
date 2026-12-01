use crate::error::{ProtocolError, Result};

/// Send credit is expressed as an absolute maximum offset, not a refillable
/// token count.  This is what makes duplicate acknowledgements and restored
/// snapshots safe: the irreversible sent frontier cannot move backwards.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SendCredit {
    maximum: u64,
    committed: u64,
    reserved: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CreditReservation {
    amount: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FlowSnapshot {
    pub maximum: u64,
    pub committed: u64,
}

impl SendCredit {
    pub fn new(maximum: u64) -> Self {
        Self {
            maximum,
            committed: 0,
            reserved: 0,
        }
    }

    pub fn restore(snapshot: FlowSnapshot) -> Result<Self> {
        if snapshot.committed > snapshot.maximum {
            return Err(ProtocolError::FlowControl {
                scope: "restored",
                attempted: snapshot.committed,
                limit: snapshot.maximum,
            });
        }
        Ok(Self {
            maximum: snapshot.maximum,
            committed: snapshot.committed,
            reserved: 0,
        })
    }

    pub fn maximum(&self) -> u64 {
        self.maximum
    }

    pub fn committed(&self) -> u64 {
        self.committed
    }

    pub fn available(&self) -> u64 {
        self.maximum
            .saturating_sub(self.committed)
            .saturating_sub(self.reserved)
    }

    pub fn raise_maximum(&mut self, maximum: u64) -> bool {
        if maximum > self.maximum {
            self.maximum = maximum;
            true
        } else {
            false
        }
    }

    pub fn reserve(&mut self, amount: u64, scope: &'static str) -> Result<CreditReservation> {
        let attempted = self
            .committed
            .checked_add(self.reserved)
            .and_then(|used| used.checked_add(amount))
            .ok_or(ProtocolError::FlowControl {
                scope,
                attempted: u64::MAX,
                limit: self.maximum,
            })?;
        if attempted > self.maximum {
            return Err(ProtocolError::FlowControl {
                scope,
                attempted,
                limit: self.maximum,
            });
        }
        self.reserved += amount;
        Ok(CreditReservation { amount })
    }

    pub fn commit(&mut self, reservation: CreditReservation) -> Result<()> {
        if reservation.amount > self.reserved {
            return Err(ProtocolError::InvalidTransition {
                object: "credit reservation",
                detail: format!(
                    "commit {} exceeds reserved {}",
                    reservation.amount, self.reserved
                ),
            });
        }
        self.reserved -= reservation.amount;
        self.committed += reservation.amount;
        Ok(())
    }

    pub fn rollback(&mut self, reservation: CreditReservation) -> Result<()> {
        if reservation.amount > self.reserved {
            return Err(ProtocolError::InvalidTransition {
                object: "credit reservation",
                detail: format!(
                    "rollback {} exceeds reserved {}",
                    reservation.amount, self.reserved
                ),
            });
        }
        self.reserved -= reservation.amount;
        Ok(())
    }

    pub fn snapshot(&self) -> FlowSnapshot {
        FlowSnapshot {
            maximum: self.maximum,
            committed: self.committed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservation_is_transactional() {
        let mut credit = SendCredit::new(10);
        let first = credit.reserve(7, "connection").unwrap();
        assert!(credit.reserve(4, "connection").is_err());
        credit.rollback(first).unwrap();
        let second = credit.reserve(10, "connection").unwrap();
        credit.commit(second).unwrap();
        assert_eq!(credit.available(), 0);
    }

    #[test]
    fn maximum_never_decreases() {
        let mut credit = SendCredit::new(10);
        assert!(!credit.raise_maximum(9));
        assert!(credit.raise_maximum(11));
        assert_eq!(credit.maximum(), 11);
    }
}

