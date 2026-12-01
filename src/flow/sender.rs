use crate::error::Result;
use crate::flow::account::{CreditReservation, SendCredit};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct StreamSendFlow {
    pub stream_id: u64,
    credit: SendCredit,
}

impl StreamSendFlow {
    pub fn new(stream_id: u64, maximum: u64) -> Self {
        Self {
            stream_id,
            credit: SendCredit::new(maximum),
        }
    }

    pub fn available(&self) -> u64 {
        self.credit.available()
    }

    pub fn committed(&self) -> u64 {
        self.credit.committed()
    }

    pub fn update_maximum(&mut self, maximum: u64) -> bool {
        self.credit.raise_maximum(maximum)
    }

    pub(crate) fn reserve(&mut self, amount: u64) -> Result<CreditReservation> {
        self.credit.reserve(amount, "stream")
    }

    pub(crate) fn commit(&mut self, reservation: CreditReservation) -> Result<()> {
        self.credit.commit(reservation)
    }

    pub(crate) fn rollback(&mut self, reservation: CreditReservation) -> Result<()> {
        self.credit.rollback(reservation)
    }
}

#[derive(Clone, Debug)]
pub struct ConnectionSendFlow {
    connection: SendCredit,
    streams: BTreeMap<u64, StreamSendFlow>,
    initial_stream_maximum: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TwoLevelReservation {
    stream_id: u64,
    connection: CreditReservation,
    stream: CreditReservation,
    amount: u64,
}

impl ConnectionSendFlow {
    pub fn new(connection_maximum: u64, initial_stream_maximum: u64) -> Self {
        Self {
            connection: SendCredit::new(connection_maximum),
            streams: BTreeMap::new(),
            initial_stream_maximum,
        }
    }

    pub fn ensure_stream(&mut self, stream_id: u64) -> &mut StreamSendFlow {
        self.streams.entry(stream_id).or_insert_with(|| {
            StreamSendFlow::new(stream_id, self.initial_stream_maximum)
        })
    }

    pub fn update_connection_maximum(&mut self, maximum: u64) -> bool {
        self.connection.raise_maximum(maximum)
    }

    pub fn update_stream_maximum(&mut self, stream_id: u64, maximum: u64) -> bool {
        self.ensure_stream(stream_id).update_maximum(maximum)
    }

    pub fn available_for(&mut self, stream_id: u64) -> u64 {
        let connection = self.connection.available();
        let stream = self.ensure_stream(stream_id).available();
        connection.min(stream)
    }

    pub fn reserve(&mut self, stream_id: u64, amount: u64) -> Result<TwoLevelReservation> {
        let connection = self.connection.reserve(amount, "connection")?;
        match self.ensure_stream(stream_id).reserve(amount) {
            Ok(stream) => Ok(TwoLevelReservation {
                stream_id,
                connection,
                stream,
                amount,
            }),
            Err(error) => {
                self.connection.rollback(connection)?;
                Err(error)
            }
        }
    }

    pub fn commit(&mut self, reservation: TwoLevelReservation) -> Result<()> {
        // Both commits are infallible after a valid reservation. Keep the
        // order explicit so a future persistent implementation can journal it.
        self.ensure_stream(reservation.stream_id)
            .commit(reservation.stream)?;
        self.connection.commit(reservation.connection)?;
        Ok(())
    }

    pub fn rollback(&mut self, reservation: TwoLevelReservation) -> Result<()> {
        self.ensure_stream(reservation.stream_id)
            .rollback(reservation.stream)?;
        self.connection.rollback(reservation.connection)?;
        Ok(())
    }

    pub fn connection_committed(&self) -> u64 {
        self.connection.committed()
    }

    pub fn stream_committed(&self, stream_id: u64) -> u64 {
        self.streams
            .get(&stream_id)
            .map(StreamSendFlow::committed)
            .unwrap_or(0)
    }

    pub fn maximums(&self, stream_id: u64) -> (u64, u64) {
        (
            self.connection.maximum(),
            self.streams
                .get(&stream_id)
                .map(|stream| stream.credit.maximum())
                .unwrap_or(self.initial_stream_maximum),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_stream_reservation_returns_connection_credit() {
        let mut flow = ConnectionSendFlow::new(100, 5);
        assert!(flow.reserve(1, 6).is_err());
        assert_eq!(flow.available_for(2), 5);
        flow.update_stream_maximum(2, 100);
        assert_eq!(flow.available_for(2), 100);
    }

    #[test]
    fn commit_charges_both_levels_once() {
        let mut flow = ConnectionSendFlow::new(100, 50);
        let reservation = flow.reserve(1, 30).unwrap();
        flow.commit(reservation).unwrap();
        assert_eq!(flow.connection_committed(), 30);
        assert_eq!(flow.stream_committed(1), 30);
    }
}

