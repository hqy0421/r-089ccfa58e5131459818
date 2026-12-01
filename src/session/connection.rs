use crate::codec::{Frame, Packet, StreamFrame};
use crate::error::{ProtocolError, Result};
use crate::flow::{ConnectionSendFlow, ReceiveCredit};
use crate::loss::{LossRecovery, SentFrame, SentPacket};
use crate::ranges::AckState;
use crate::session::config::SessionConfig;
use crate::session::event::ConnectionEvent;
use crate::stream::{RecvStream, SendStream};
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectionState {
    Active,
    Draining { code: u64, reason: String },
    Closed { code: u64, reason: String },
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConnectionStats {
    pub packets_sent: u64,
    pub packets_received: u64,
    pub packets_lost: u64,
    pub packets_acked: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
    pub unique_stream_bytes_received: u64,
    pub duplicate_stream_bytes_received: u64,
    pub retransmitted_stream_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamRead {
    pub data: Vec<u8>,
    pub finished: bool,
    pub reset_code: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Connection {
    id: u64,
    config: SessionConfig,
    state: ConnectionState,
    next_packet_number: u64,
    next_stream_id: u64,
    send_streams: BTreeMap<u64, SendStream>,
    recv_streams: BTreeMap<u64, RecvStream>,
    send_flow: ConnectionSendFlow,
    receive_flow: ReceiveCredit,
    ack_state: AckState,
    loss: LossRecovery,
    control_queue: VecDeque<Frame>,
    stream_round_robin: VecDeque<u64>,
    events: VecDeque<ConnectionEvent>,
    stats: ConnectionStats,
}

impl Connection {
    pub fn new(id: u64, config: SessionConfig) -> Self {
        Self {
            id,
            next_packet_number: 0,
            next_stream_id: 0,
            send_streams: BTreeMap::new(),
            recv_streams: BTreeMap::new(),
            send_flow: ConnectionSendFlow::new(
                config.connection_send_limit,
                config.stream_send_limit,
            ),
            receive_flow: ReceiveCredit::new(
                config.connection_receive_window,
                config.stream_receive_window,
            ),
            ack_state: AckState::new(
                config.maximum_packet_ranges,
                config.maximum_ack_ranges,
            ),
            loss: LossRecovery::new(config.initial_rtt_micros),
            state: ConnectionState::Active,
            control_queue: VecDeque::new(),
            stream_round_robin: VecDeque::new(),
            events: VecDeque::new(),
            stats: ConnectionStats::default(),
            config,
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn state(&self) -> &ConnectionState {
        &self.state
    }

    pub fn stats(&self) -> &ConnectionStats {
        &self.stats
    }

    pub fn open_stream(&mut self) -> Result<u64> {
        self.ensure_active()?;
        let stream_id = self.next_stream_id;
        self.next_stream_id += 1;
        self.ensure_send_stream(stream_id);
        self.control_queue
            .push_back(Frame::OpenStream { stream_id });
        self.events
            .push_back(ConnectionEvent::StreamOpened { stream_id });
        Ok(stream_id)
    }

    pub fn write_stream(&mut self, stream_id: u64, data: &[u8]) -> Result<Range<u64>> {
        self.ensure_active()?;
        Ok(self.ensure_send_stream(stream_id).write(data)?)
    }

    pub fn finish_stream(&mut self, stream_id: u64) -> Result<u64> {
        self.ensure_active()?;
        self.ensure_send_stream(stream_id).finish()
    }

    pub fn reset_stream(&mut self, stream_id: u64, code: u64) -> Result<()> {
        self.ensure_active()?;
        let final_size = self.ensure_send_stream(stream_id).reset(code)?;
        self.control_queue.push_back(Frame::ResetStream {
            stream_id,
            code,
            final_size,
        });
        Ok(())
    }

    pub fn stop_sending(&mut self, stream_id: u64, code: u64) -> Result<()> {
        self.ensure_active()?;
        self.control_queue
            .push_back(Frame::StopSending { stream_id, code });
        Ok(())
    }

    pub fn close(&mut self, code: u64, reason: impl Into<String>) {
        let reason = reason.into();
        if matches!(self.state, ConnectionState::Active) {
            self.state = ConnectionState::Draining {
                code,
                reason: reason.clone(),
            };
            self.control_queue
                .push_back(Frame::ConnectionClose { code, reason });
        }
    }

    pub fn poll_transmit(&mut self, now_micros: u64) -> Result<Option<Vec<u8>>> {
        if matches!(self.state, ConnectionState::Closed { .. }) {
            return Ok(None);
        }

        // Time-driven loss settlement runs on every transmit pass. Every
        // settled packet is removed from LossRecovery's in-flight map exactly
        // once, so this scan and the loss scan inside an Ack callback can never
        // restore the same packet's frames a second time.
        self.poll_loss_timeouts(now_micros)?;

        if self.loss.take_probe(now_micros) && self.control_queue.is_empty() {
            self.control_queue.push_back(Frame::Ping);
        }

        let packet_number = self.next_packet_number;
        let mut frames = Vec::new();
        let mut sent_frames = Vec::new();
        let mut stream_reservation = None;

        if let Some(ack) = self.ack_state.build(now_micros) {
            frames.push(Frame::Ack(ack));
        }
        while frames.len() < 4 {
            let Some(frame) = self.control_queue.pop_front() else {
                break;
            };
            sent_frames.push(SentFrame::Control {
                key: control_key(&frame),
            });
            frames.push(frame);
        }

        if frames.len() < 4 {
            let candidates = self.stream_round_robin.len();
            for _ in 0..candidates {
                let Some(stream_id) = self.stream_round_robin.pop_front() else {
                    break;
                };
                self.stream_round_robin.push_back(stream_id);
                let fresh_credit = self.send_flow.available_for(stream_id);
                let maximum_payload = self.config.maximum_datagram_size.saturating_sub(128);
                let prepared = self
                    .send_streams
                    .get_mut(&stream_id)
                    .and_then(|stream| stream.prepare(maximum_payload, fresh_credit));
                let Some(prepared) = prepared else {
                    continue;
                };
                if prepared.fresh_bytes > 0 {
                    match self.send_flow.reserve(stream_id, prepared.fresh_bytes) {
                        Ok(reservation) => stream_reservation = Some(reservation),
                        Err(error) => {
                            self.send_streams
                                .get_mut(&stream_id)
                                .expect("selected stream exists")
                                .on_lost(
                                    prepared.frame.offset
                                        ..prepared.frame.offset + prepared.frame.data.len() as u64,
                                    prepared.frame.fin,
                                )?;
                            return Err(error);
                        }
                    }
                }
                if prepared.retransmission {
                    self.stats.retransmitted_stream_bytes += prepared.frame.data.len() as u64;
                }
                let range = prepared.frame.offset
                    ..prepared.frame.offset + prepared.frame.data.len() as u64;
                sent_frames.push(SentFrame::Stream {
                    stream_id,
                    range: range.clone(),
                    fin: prepared.frame.fin,
                });
                frames.push(Frame::Stream(prepared.frame));
                break;
            }
        }

        if frames.is_empty() {
            return Ok(None);
        }
        let packet = Packet::new(self.id, packet_number, frames);
        let encoded = match packet.encode() {
            Ok(encoded) => encoded,
            Err(error) => {
                if let Some(reservation) = stream_reservation {
                    self.send_flow.rollback(reservation)?;
                }
                for sent in sent_frames {
                    self.restore_lost_frame(sent)?;
                }
                return Err(error);
            }
        };
        if let Some(reservation) = stream_reservation {
            self.send_flow.commit(reservation)?;
        }
        self.next_packet_number += 1;
        self.stats.packets_sent += 1;
        self.stats.bytes_sent += encoded.len() as u64;
        self.loss.on_packet_sent(SentPacket {
            packet_number,
            sent_at_micros: now_micros,
            bytes: encoded.len(),
            ack_eliciting: packet.ack_eliciting(),
            frames: sent_frames,
            probe: packet.frames.iter().any(|frame| matches!(frame, Frame::Ping)),
        })?;
        if let ConnectionState::Draining { code, reason } = self.state.clone() {
            if packet
                .frames
                .iter()
                .any(|frame| matches!(frame, Frame::ConnectionClose { .. }))
            {
                self.state = ConnectionState::Closed { code, reason };
            }
        }
        Ok(Some(encoded))
    }

    pub fn receive_datagram(&mut self, datagram: &[u8], now_micros: u64) -> Result<()> {
        self.ensure_not_closed()?;
        let packet = Packet::decode(datagram)?;
        if packet.header.connection_id != self.id {
            return Err(ProtocolError::ConnectionIdMismatch {
                expected: self.id,
                received: packet.header.connection_id,
            });
        }
        self.stats.packets_received += 1;
        self.stats.bytes_received += datagram.len() as u64;
        let fresh_packet = if packet.ack_eliciting() {
            self.ack_state
                .observe(packet.header.packet_number, now_micros)?
        } else {
            // ACK-only packets are intentionally not acknowledged. Processing
            // duplicate absolute ACK information is harmless and avoids an
            // ACK-of-ACK loop between otherwise idle peers.
            true
        };
        if !fresh_packet {
            return Ok(());
        }

        for frame in packet.frames {
            self.handle_frame(frame, now_micros)?;
        }
        Ok(())
    }

    pub fn read_stream(&mut self, stream_id: u64, maximum: usize) -> Result<StreamRead> {
        let Some(stream) = self.recv_streams.get_mut(&stream_id) else {
            return Ok(StreamRead {
                data: Vec::new(),
                finished: false,
                reset_code: None,
            });
        };
        let data = stream.read(maximum)?;
        if !data.is_empty() {
            let update = self.receive_flow.on_consumed(stream_id, data.len() as u64)?;
            if let Some(maximum) = update.connection_maximum {
                self.control_queue.push_back(Frame::MaxData { maximum });
                self.events.push_back(ConnectionEvent::CreditRaised {
                    stream_id: None,
                    maximum,
                });
            }
            if let Some((stream_id, maximum)) = update.stream_maximum {
                self.control_queue
                    .push_back(Frame::MaxStreamData { stream_id, maximum });
                self.events.push_back(ConnectionEvent::CreditRaised {
                    stream_id: Some(stream_id),
                    maximum,
                });
            }
        }
        Ok(StreamRead {
            data,
            finished: stream.finished(),
            reset_code: stream.reset_code(),
        })
    }

    pub fn drain_events(&mut self) -> Vec<ConnectionEvent> {
        self.events.drain(..).collect()
    }

    pub fn next_deadline(&self) -> Option<u64> {
        self.loss.next_deadline()
    }

    pub fn stream_ids(&self) -> Vec<u64> {
        self.recv_streams
            .keys()
            .chain(self.send_streams.keys())
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub fn in_flight_packets(&self) -> usize {
        self.loss.in_flight_packets()
    }

    fn handle_frame(&mut self, frame: Frame, now_micros: u64) -> Result<()> {
        match frame {
            Frame::Ping => Ok(()),
            Frame::Ack(ack) => {
                let outcome = self.loss.on_ack(&ack, now_micros)?;
                for packet in outcome.newly_acked {
                    self.stats.packets_acked += 1;
                    self.events.push_back(ConnectionEvent::PacketAcknowledged {
                        packet_number: packet.packet_number,
                    });
                    for frame in packet.frames {
                        if let SentFrame::Stream {
                            stream_id,
                            range,
                            fin,
                        } = frame
                        {
                            if let Some(stream) = self.send_streams.get_mut(&stream_id) {
                                stream.on_acked(range.clone(), fin)?;
                                self.events.push_back(
                                    ConnectionEvent::StreamDataAcknowledged { stream_id, range },
                                );
                            }
                        }
                    }
                }
                for packet in outcome.newly_lost {
                    self.settle_lost_packet(packet)?;
                }
                Ok(())
            }
            Frame::OpenStream { stream_id } => {
                self.ensure_recv_stream(stream_id);
                self.events
                    .push_back(ConnectionEvent::StreamOpened { stream_id });
                Ok(())
            }
            Frame::Stream(frame) => self.handle_stream_frame(frame),
            Frame::MaxData { maximum } => {
                self.send_flow.update_connection_maximum(maximum);
                Ok(())
            }
            Frame::MaxStreamData { stream_id, maximum } => {
                self.send_flow.update_stream_maximum(stream_id, maximum);
                Ok(())
            }
            Frame::ResetStream {
                stream_id,
                code,
                final_size,
            } => {
                let mut staged = self.ensure_recv_stream(stream_id).clone();
                let remaining = staged.reset(code, final_size)?;
                if remaining > 0 {
                    self.receive_flow.authorize(stream_id, final_size, remaining)?;
                }
                self.recv_streams.insert(stream_id, staged);
                self.events.push_back(ConnectionEvent::StreamReset {
                    stream_id,
                    code,
                    final_size,
                });
                Ok(())
            }
            Frame::StopSending { stream_id, code } => {
                let final_size = self.ensure_send_stream(stream_id).reset(code)?;
                self.control_queue.push_back(Frame::ResetStream {
                    stream_id,
                    code,
                    final_size,
                });
                Ok(())
            }
            Frame::ConnectionClose { code, reason } => {
                self.state = ConnectionState::Closed {
                    code,
                    reason: reason.clone(),
                };
                self.events
                    .push_back(ConnectionEvent::ConnectionClosed { code, reason });
                Ok(())
            }
        }
    }

    fn handle_stream_frame(&mut self, frame: StreamFrame) -> Result<()> {
        let end = frame
            .offset
            .checked_add(frame.data.len() as u64)
            .ok_or(ProtocolError::InvalidRange {
                start: frame.offset,
                end: 0,
            })?;
        // Stage the stream mutation until both byte/overlap validation and the
        // connection+stream credit check succeed. A rejected datagram must not
        // leave a hidden fragment that can be read later.
        let mut staged = self.ensure_recv_stream(frame.stream_id).clone();
        let report = staged.ingest(frame.offset, &frame.data, frame.fin)?;
        self.receive_flow
            .authorize(frame.stream_id, end, report.unique_bytes)?;
        self.recv_streams.insert(frame.stream_id, staged);
        self.stats.unique_stream_bytes_received += report.unique_bytes;
        self.stats.duplicate_stream_bytes_received += report.duplicate_bytes;
        self.events.push_back(ConnectionEvent::StreamReadable {
            stream_id: frame.stream_id,
            contiguous_end: report.contiguous_end,
        });
        if let Some(final_size) = report.final_size {
            if report.contiguous_end >= final_size {
                self.events.push_back(ConnectionEvent::StreamFinished {
                    stream_id: frame.stream_id,
                    final_size,
                });
            }
        }
        Ok(())
    }

    fn ensure_send_stream(&mut self, stream_id: u64) -> &mut SendStream {
        self.send_flow.ensure_stream(stream_id);
        if !self.stream_round_robin.contains(&stream_id) {
            self.stream_round_robin.push_back(stream_id);
        }
        self.send_streams
            .entry(stream_id)
            .or_insert_with(|| SendStream::new(stream_id))
    }

    fn ensure_recv_stream(&mut self, stream_id: u64) -> &mut RecvStream {
        let maximum_ranges = self.config.maximum_stream_ranges;
        let maximum_hole_bytes = self.config.maximum_hole_bytes;
        self.recv_streams.entry(stream_id).or_insert_with(|| {
            RecvStream::new(stream_id, maximum_ranges, maximum_hole_bytes)
        })
    }

    /// Runs the threshold/time loss scan and restores every lost packet's
    /// frames. Safe to invoke from a timer or the transmit loop: `detect_lost`
    /// removes packets from the in-flight map, so a packet already settled by
    /// an Ack callback is never reported here (and vice versa).
    pub fn poll_loss_timeouts(&mut self, now_micros: u64) -> Result<()> {
        if matches!(self.state, ConnectionState::Closed { .. }) {
            return Ok(());
        }
        let lost = self.loss.detect_lost(now_micros);
        for packet in lost {
            self.settle_lost_packet(packet)?;
        }
        Ok(())
    }

    fn settle_lost_packet(&mut self, packet: SentPacket) -> Result<()> {
        self.stats.packets_lost += 1;
        self.events.push_back(ConnectionEvent::PacketLost {
            packet_number: packet.packet_number,
        });
        for frame in packet.frames {
            self.restore_lost_frame(frame)?;
        }
        Ok(())
    }

    fn restore_lost_frame(&mut self, frame: SentFrame) -> Result<()> {
        match frame {
            SentFrame::Stream {
                stream_id,
                range,
                fin,
            } => self.ensure_send_stream(stream_id).on_lost(range, fin),
            SentFrame::Control { key } => {
                if key != "ack" {
                    // Control frames are idempotent absolute updates. Recreate
                    // only frames whose semantic payload is encoded in the key.
                    if let Some(frame) = parse_control_key(&key) {
                        self.control_queue.push_back(frame);
                    }
                }
                Ok(())
            }
        }
    }

    fn ensure_active(&self) -> Result<()> {
        match &self.state {
            ConnectionState::Active => Ok(()),
            ConnectionState::Draining { code, reason }
            | ConnectionState::Closed { code, reason } => Err(ProtocolError::ConnectionClosed {
                code: *code,
                reason: reason.clone(),
            }),
        }
    }

    fn ensure_not_closed(&self) -> Result<()> {
        match &self.state {
            ConnectionState::Closed { code, reason } => Err(ProtocolError::ConnectionClosed {
                code: *code,
                reason: reason.clone(),
            }),
            _ => Ok(()),
        }
    }
}

fn control_key(frame: &Frame) -> String {
    match frame {
        Frame::Ping => "ping".into(),
        Frame::Ack(_) => "ack".into(),
        Frame::OpenStream { stream_id } => format!("open:{stream_id}"),
        Frame::MaxData { maximum } => format!("max-data:{maximum}"),
        Frame::MaxStreamData { stream_id, maximum } => {
            format!("max-stream:{stream_id}:{maximum}")
        }
        Frame::ResetStream {
            stream_id,
            code,
            final_size,
        } => format!("reset:{stream_id}:{code}:{final_size}"),
        Frame::StopSending { stream_id, code } => format!("stop:{stream_id}:{code}"),
        Frame::ConnectionClose { code, reason } => format!("close:{code}:{reason}"),
        Frame::Stream(_) => "stream".into(),
    }
}

fn parse_control_key(key: &str) -> Option<Frame> {
    let mut parts = key.split(':');
    match parts.next()? {
        "ping" => Some(Frame::Ping),
        "open" => Some(Frame::OpenStream {
            stream_id: parts.next()?.parse().ok()?,
        }),
        "max-data" => Some(Frame::MaxData {
            maximum: parts.next()?.parse().ok()?,
        }),
        "max-stream" => Some(Frame::MaxStreamData {
            stream_id: parts.next()?.parse().ok()?,
            maximum: parts.next()?.parse().ok()?,
        }),
        "reset" => Some(Frame::ResetStream {
            stream_id: parts.next()?.parse().ok()?,
            code: parts.next()?.parse().ok()?,
            final_size: parts.next()?.parse().ok()?,
        }),
        "stop" => Some(Frame::StopSending {
            stream_id: parts.next()?.parse().ok()?,
            code: parts.next()?.parse().ok()?,
        }),
        "close" => Some(Frame::ConnectionClose {
            code: parts.next()?.parse().ok()?,
            reason: parts.collect::<Vec<_>>().join(":"),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pump(left: &mut Connection, right: &mut Connection, mut now: u64) {
        for _ in 0..100 {
            let mut progressed = false;
            if let Some(packet) = left.poll_transmit(now).unwrap() {
                right.receive_datagram(&packet, now + 10).unwrap();
                progressed = true;
            }
            if let Some(packet) = right.poll_transmit(now + 20).unwrap() {
                left.receive_datagram(&packet, now + 30).unwrap();
                progressed = true;
            }
            now += 100;
            if !progressed {
                break;
            }
        }
    }

    #[test]
    fn two_streams_deliver_independent_bytes() {
        let config = SessionConfig::default();
        let mut left = Connection::new(99, config.clone());
        let mut right = Connection::new(99, config);
        let first = left.open_stream().unwrap();
        let second = left.open_stream().unwrap();
        left.write_stream(first, b"alpha").unwrap();
        left.finish_stream(first).unwrap();
        left.write_stream(second, b"beta").unwrap();
        left.finish_stream(second).unwrap();
        pump(&mut left, &mut right, 0);
        assert_eq!(right.read_stream(first, 100).unwrap().data, b"alpha");
        assert_eq!(right.read_stream(second, 100).unwrap().data, b"beta");
    }

    #[test]
    fn reset_one_stream_keeps_connection_and_other_stream_alive() {
        let config = SessionConfig::default();
        let mut left = Connection::new(100, config.clone());
        let mut right = Connection::new(100, config);
        let reset = left.open_stream().unwrap();
        let live = left.open_stream().unwrap();
        left.write_stream(reset, b"discard").unwrap();
        left.reset_stream(reset, 7).unwrap();
        left.write_stream(live, b"survives").unwrap();
        left.finish_stream(live).unwrap();
        pump(&mut left, &mut right, 0);
        assert!(matches!(
            right.read_stream(reset, 100),
            Err(ProtocolError::StreamReset { code: 7, .. })
        ));
        assert_eq!(right.read_stream(live, 100).unwrap().data, b"survives");
        assert_eq!(right.state(), &ConnectionState::Active);
    }
}
