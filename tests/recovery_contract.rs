//! Regression contract for selective loss recovery.
//!
//! These tests pin the invariants of the fix for the bug where a lost packet
//! caused its whole original frame to be re-queued, re-sending stream offsets
//! that other packets had already acknowledged:
//!
//! * retransmission covers only the packet's still-unacknowledged offsets;
//! * original absolute offsets and bytes are preserved;
//! * FIN is re-sent only while its final size is unacknowledged;
//! * ack callback + timeout settling the same packet creates at most one
//!   pending interval;
//! * retransmission consumes no fresh flow credit;
//! * the send buffer is reclaimed only after its fragments are acknowledged.

use std::collections::VecDeque;
use std::ops::Range;
use streambraid::codec::{AckFrame, Frame, Packet};
use streambraid::session::{Connection, SessionConfig};
use streambraid::stream::SendStream;

fn prepare_ranges(
    stream: &mut SendStream,
    payload: usize,
    credit: u64,
) -> Vec<(Range<u64>, bool, bool, Vec<u8>)> {
    let mut out = Vec::new();
    while let Some(prepared) = stream.prepare(payload, credit) {
        out.push((
            prepared.frame.offset..prepared.frame.offset + prepared.frame.data.len() as u64,
            prepared.frame.fin,
            prepared.retransmission,
            prepared.frame.data,
        ));
    }
    out
}

#[test]
fn retransmit_skips_intervals_acknowledged_by_other_packets() {
    let mut stream = SendStream::new(1);
    stream.write(b"abcdefghijkl").unwrap(); // offsets 0..12
    let first = stream.prepare(12, 12).unwrap();
    assert_eq!(first.frame.offset, 0);
    assert_eq!(first.frame.data, b"abcdefghijkl");

    // Another packet already confirmed the middle interval 4..8.
    stream.on_acked(4..8, false).unwrap();
    // The packet carrying the whole 0..12 frame is declared lost.
    stream.on_lost(0..12, false).unwrap();

    let frames = prepare_ranges(&mut stream, 12, 0);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].0, 0..4);
    assert_eq!(frames[0].3, b"abcd");
    assert!(frames[0].2, "first retry must be marked retransmission");
    assert_eq!(frames[1].0, 8..12);
    assert_eq!(frames[1].3, b"ijkl");
    assert!(frames[1].2);
    // The already-acknowledged middle bytes are never re-sent.
    assert!(frames
        .iter()
        .all(|(range, _, _, _)| !range.contains(&4) && !range.contains(&7)));
}

#[test]
fn fin_rides_the_last_missing_piece_at_its_original_offset() {
    let mut stream = SendStream::new(2);
    stream.write(b"abcdefghijkl").unwrap();
    stream.finish().unwrap(); // immutable final size 12
    let original = stream.prepare(12, 12).unwrap();
    assert!(original.frame.fin);
    assert_eq!(original.frame.offset, 0);

    // A different packet acknowledges the middle of the FIN-bearing frame.
    stream.on_acked(4..8, false).unwrap();
    stream.on_lost(0..12, true).unwrap();

    let frames = prepare_ranges(&mut stream, 12, 0);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].0, 0..4);
    assert!(!frames[0].1, "FIN stays on the tail piece");
    assert_eq!(frames[1].0, 8..12);
    assert!(frames[1].1, "tail piece ending at final size carries FIN");
    assert_eq!(frames[1].3, b"ijkl");
    assert!(frames[1].2);

    // Acknowledging the FIN completes the send direction.
    stream.on_acked(8..12, true).unwrap();
    assert!(stream.finished());

    // A later stale loss report with FIN set must not revive a FIN marker.
    stream.on_lost(8..12, true).unwrap();
    assert!(prepare_ranges(&mut stream, 12, 0)
        .iter()
        .all(|(_, fin, _, _)| !*fin));
}

#[test]
fn standalone_fin_is_retransmitted_until_its_final_size_is_acked() {
    // Zero-data stream: the very first frame is a standalone FIN at 0..0.
    let mut stream = SendStream::new(3);
    stream.finish().unwrap();
    let fin = stream.prepare(10, 0).unwrap();
    assert!(fin.frame.fin);
    assert_eq!(fin.frame.offset, 0);

    stream.on_lost(0..0, true).unwrap();
    let retry = stream.prepare(10, 0).expect("lost standalone FIN must be re-queued");
    assert!(retry.retransmission);
    assert_eq!(retry.fresh_bytes, 0);
    assert!(retry.frame.fin);
    assert_eq!(retry.frame.offset, 0);

    // Once the FIN is acknowledged, a duplicate loss report creates nothing.
    stream.on_acked(0..0, true).unwrap();
    assert!(stream.finished());
    stream.on_lost(0..0, true).unwrap();
    assert!(stream.prepare(10, 0).is_none());
}

#[test]
fn standalone_fin_survives_prefix_buffer_reclaim() {
    let mut stream = SendStream::new(4);
    stream.write(b"abc").unwrap();
    let data = stream.prepare(10, 10).unwrap(); // data sent before finish
    assert!(!data.frame.fin);
    stream.finish().unwrap(); // final size 3
    let fin = stream.prepare(10, 10).unwrap(); // standalone FIN at 3..3
    assert!(fin.frame.fin);
    assert!(fin.frame.data.is_empty());

    // The data interval is acknowledged and its prefix buffer reclaimed...
    stream.on_acked(0..3, false).unwrap();
    assert_eq!(stream.buffered_bytes(), 0);
    // ...then the standalone FIN packet is declared lost.
    stream.on_lost(3..3, true).unwrap();
    let retry = stream.prepare(10, 0).expect("FIN marker must survive reclaim");
    assert!(retry.retransmission);
    assert!(retry.frame.fin);
    assert_eq!(retry.frame.offset, 3);
    assert!(retry.frame.data.is_empty());

    stream.on_acked(3..3, true).unwrap();
    assert!(stream.finished());
}

#[test]
fn duplicate_loss_reports_queue_each_interval_once() {
    let mut stream = SendStream::new(5);
    stream.write(b"abcdefgh").unwrap();
    stream.prepare(8, 8).unwrap();

    // The ack callback and the timeout scan settle the same packet.
    stream.on_lost(0..8, false).unwrap();
    stream.on_lost(0..8, false).unwrap();

    let frames = prepare_ranges(&mut stream, 8, 0);
    assert_eq!(frames.len(), 1, "at most one pending interval");
    assert_eq!(frames[0].0, 0..8);
    assert_eq!(frames[0].3, b"abcdefgh");
}

#[test]
fn retransmit_splitting_preserves_offsets_order_and_bytes() {
    let mut stream = SendStream::new(6);
    stream.write(b"0123456789").unwrap();
    stream.prepare(10, 10).unwrap();
    stream.on_lost(0..10, false).unwrap();

    let frames = prepare_ranges(&mut stream, 3, 0);
    let expected = [
        (0..3, b"012" as &[u8]),
        (3..6, b"345"),
        (6..9, b"678"),
        (9..10, b"9"),
    ];
    assert_eq!(frames.len(), expected.len());
    let mut rebuilt = Vec::new();
    for (frame, (range, bytes)) in frames.iter().zip(expected.iter()) {
        assert_eq!(frame.0, *range);
        assert_eq!(frame.3, *bytes);
        assert!(frame.2);
        rebuilt.extend_from_slice(&frame.3);
    }
    assert_eq!(rebuilt, b"0123456789");
}

#[test]
fn buffer_is_reclaimed_only_as_fragments_are_acknowledged() {
    let mut stream = SendStream::new(7);
    stream.write(b"abcdefghijkl").unwrap();
    stream.prepare(12, 12).unwrap();
    stream.on_lost(0..12, false).unwrap();

    // Send the first 4-byte fragment and acknowledge it.
    let f0 = stream.prepare(4, 0).unwrap();
    assert_eq!(f0.frame.offset, 0);
    stream.on_acked(0..4, false).unwrap();
    assert_eq!(stream.buffered_bytes(), 8, "only the acked prefix is reclaimed");

    // Second fragment: its acknowledgement advances the prefix again while the
    // remaining retransmit interval still addresses retained bytes.
    let f1 = stream.prepare(4, 0).unwrap();
    assert_eq!(f1.frame.offset, 4);
    stream.on_acked(4..8, false).unwrap();
    assert_eq!(stream.buffered_bytes(), 4);

    let f2 = stream.prepare(4, 0).unwrap();
    assert_eq!(f2.frame.offset, 8);
    stream.on_acked(8..12, false).unwrap();
    assert_eq!(stream.buffered_bytes(), 0, "all fragments acked -> safe reclaim");
}

#[test]
fn callbacks_after_reset_are_ignored() {
    let mut stream = SendStream::new(8);
    stream.write(b"abcdefgh").unwrap();
    stream.prepare(8, 8).unwrap();
    let final_size = stream.reset(9).unwrap();
    assert_eq!(final_size, 8);
    stream.on_lost(0..8, false).unwrap();
    stream.on_acked(0..8, false).unwrap();
    stream.on_lost(0..8, true).unwrap();
    assert!(stream.prepare(8, 0).is_none());
}

#[test]
fn retransmission_with_zero_credit_is_still_sent() {
    // Stream credit is exhausted by the single fresh 4-byte reservation.
    let mut config = SessionConfig::default();
    config.stream_send_limit = 4;
    let mut connection = Connection::new(11, config);
    let stream_id = connection.open_stream().unwrap();
    connection.write_stream(stream_id, b"abcdefghij").unwrap();
    connection.finish_stream(stream_id).unwrap();

    // Drain the initial burst. Credit allows exactly one fresh stream frame
    // of 4 bytes; the OpenStream control frame is bundled into its packet.
    let mut initial_stream_frames = Vec::new();
    for _ in 0..8 {
        match connection.poll_transmit(0).unwrap() {
            Some(datagram) => {
                let packet = Packet::decode(&datagram).unwrap();
                for frame in &packet.frames {
                    if let Frame::Stream(sf) = frame {
                        initial_stream_frames.push(sf.clone());
                    }
                }
            }
            None => break,
        }
    }
    assert_eq!(initial_stream_frames.len(), 1);
    assert_eq!(initial_stream_frames[0].offset, 0);
    assert_eq!(initial_stream_frames[0].data, b"abcd");
    assert!(!initial_stream_frames[0].fin, "FIN size is 10, this chunk ends at 4");

    // An Ack whose reported horizon lies far ahead triggers the packet-
    // threshold loss rule inside the Ack callback. This is the same shared
    // settlement routine the timeout scan invokes.
    let horizon_ack = Packet::new(
        11,
        900,
        vec![Frame::Ack(AckFrame {
            delay_micros: 0,
            ranges: vec![100..101],
        })],
    )
    .encode()
    .unwrap();
    connection.receive_datagram(&horizon_ack, 0).unwrap();
    assert_eq!(connection.stats().packets_lost, 1);

    // Zero available credit must not block the retransmission.
    let datagram = connection.poll_transmit(0).unwrap().expect("retransmit packet");
    let packet = Packet::decode(&datagram).unwrap();
    let stream_frames: Vec<_> = packet
        .frames
        .iter()
        .filter_map(|f| match f {
            Frame::Stream(sf) => Some(sf.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(stream_frames.len(), 1);
    assert_eq!(stream_frames[0].offset, 0);
    assert_eq!(stream_frames[0].data, b"abcd");
    assert!(!stream_frames[0].fin);
    assert_eq!(connection.stats().retransmitted_stream_bytes, 4);
}

#[test]
fn timeout_scan_and_late_ack_settle_packet_once() {
    let config = SessionConfig::default();
    let mut left = Connection::new(77, config);
    let stream_id = left.open_stream().unwrap();
    let payload: Vec<u8> = (0..4000).map(|i| (i % 251) as u8).collect();
    left.write_stream(stream_id, &payload).unwrap();
    left.finish_stream(stream_id).unwrap();

    let mut initial_packets = Vec::new();
    for _ in 0..16 {
        match left.poll_transmit(0).unwrap() {
            Some(datagram) => initial_packets.push(Packet::decode(&datagram).unwrap()),
            None => break,
        }
    }
    let data_packets = initial_packets
        .iter()
        .filter(|p| p.frames.iter().any(|f| matches!(f, Frame::Stream(_))))
        .count();
    assert_eq!(data_packets, 4, "1072/1072/1072/784 byte chunks");
    let packet_count = initial_packets.len() as u64;

    // Phase 1: a realistic Ack confirms the first packet (pn 0, which also
    // carried OpenStream). This installs the ack horizon that lets the
    // time-based loss scan run.
    let ack_first = Packet::new(
        77,
        900,
        vec![Frame::Ack(AckFrame {
            delay_micros: 0,
            ranges: vec![0..1],
        })],
    )
    .encode()
    .unwrap();
    left.receive_datagram(&ack_first, 0).unwrap();
    assert_eq!(left.stats().packets_acked, 1);
    assert_eq!(left.stats().packets_lost, 0);

    // Phase 2: the timeout scan settles the remaining three packets exactly
    // once; a second scan has nothing left.
    left.poll_loss_timeouts(2_000_000).unwrap();
    assert_eq!(left.stats().packets_lost, 3);
    left.poll_loss_timeouts(2_000_000).unwrap();
    assert_eq!(left.stats().packets_lost, 3);

    // Phase 3: a stale broad Ack covering the same packet numbers arrives
    // afterwards. Those packets are already removed from the in-flight map,
    // so it must neither ack nor lose them a second time.
    let ack_all = Packet::new(
        77,
        901,
        vec![Frame::Ack(AckFrame {
            delay_micros: 0,
            ranges: vec![0..packet_count],
        })],
    )
    .encode()
    .unwrap();
    left.receive_datagram(&ack_all, 2_000_000).unwrap();
    assert_eq!(left.stats().packets_acked, 1);
    assert_eq!(left.stats().packets_lost, 3);

    // Recovery re-sends exactly the still-unacknowledged suffix at its
    // original absolute offsets; the acked prefix 0..1072 is never re-sent.
    let mut recovered = Vec::new();
    let mut offsets = Vec::new();
    let mut fin_at = Vec::new();
    for _ in 0..16 {
        match left.poll_transmit(2_000_000).unwrap() {
            Some(datagram) => {
                let packet = Packet::decode(&datagram).unwrap();
                for frame in &packet.frames {
                    if let Frame::Stream(sf) = frame {
                        offsets.push(sf.offset);
                        recovered.extend_from_slice(&sf.data);
                        if sf.fin {
                            fin_at.push(sf.offset);
                        }
                    }
                }
            }
            None => break,
        }
    }
    assert_eq!(offsets, vec![1072, 2144, 3216]);
    assert_eq!(recovered, payload[1072..]);
    // The final 784-byte piece at offset 3216 carries the FIN.
    assert_eq!(fin_at, vec![3216]);
    assert_eq!(left.stats().retransmitted_stream_bytes, 4000 - 1072);
}

#[test]
fn ack_callback_settles_all_before_timeout_scan() {
    let config = SessionConfig::default();
    let mut left = Connection::new(88, config);
    let stream_id = left.open_stream().unwrap();
    let payload: Vec<u8> = (0..4000).map(|i| (i % 251) as u8).collect();
    left.write_stream(stream_id, &payload).unwrap();
    left.finish_stream(stream_id).unwrap();
    for _ in 0..16 {
        if left.poll_transmit(0).unwrap().is_none() {
            break;
        }
    }

    // One Ack callback acknowledges every packet (the last carries FIN).
    let ack_all = Packet::new(
        88,
        900,
        vec![Frame::Ack(AckFrame {
            delay_micros: 0,
            ranges: vec![0..4],
        })],
    )
    .encode()
    .unwrap();
    left.receive_datagram(&ack_all, 0).unwrap();
    assert_eq!(left.stats().packets_acked, 4);
    assert_eq!(left.stats().packets_lost, 0);

    // The later timeout scans must find no in-flight packet to repair.
    left.poll_loss_timeouts(2_000_000).unwrap();
    left.poll_loss_timeouts(2_000_000).unwrap();
    assert_eq!(left.stats().packets_lost, 0);

    let mut stream_frames = 0;
    for _ in 0..8 {
        match left.poll_transmit(2_000_000).unwrap() {
            Some(datagram) => {
                let packet = Packet::decode(&datagram).unwrap();
                stream_frames += packet
                    .frames
                    .iter()
                    .filter(|f| matches!(f, Frame::Stream(_)))
                    .count();
            }
            None => break,
        }
    }
    assert_eq!(stream_frames, 0);
    assert_eq!(left.stats().retransmitted_stream_bytes, 0);
}

#[test]
fn end_to_end_tiny_mtu_drop_recovers_exact_bytes() {
    let mut config = SessionConfig::default();
    config.maximum_datagram_size = 256; // -> 128 byte stream payloads
    let mut left = Connection::new(51, config.clone());
    let mut right = Connection::new(51, config);
    let stream_id = left.open_stream().unwrap();
    let data: Vec<u8> = (0..600).map(|i| (i * 7 + 3) as u8).collect();
    left.write_stream(stream_id, &data).unwrap();
    left.finish_stream(stream_id).unwrap();

    let mut l2r = VecDeque::new();
    let mut r2l = VecDeque::new();
    let mut now = 0_u64;
    let mut delivered = Vec::new();
    let drop = [1_u64, 3];
    for _ in 0..400 {
        if let Some(datagram) = left.poll_transmit(now).unwrap() {
            let packet = Packet::decode(&datagram).unwrap();
            if !drop.contains(&packet.header.packet_number) {
                l2r.push_back(datagram);
            }
        }
        if let Some(datagram) = right.poll_transmit(now + 1_000).unwrap() {
            r2l.push_back(datagram);
        }
        if let Some(datagram) = l2r.pop_front() {
            right.receive_datagram(&datagram, now + 2_000).unwrap();
        }
        if let Some(datagram) = r2l.pop_front() {
            left.receive_datagram(&datagram, now + 3_000).unwrap();
        }
        loop {
            let read = right.read_stream(stream_id, 4096).unwrap();
            if read.data.is_empty() {
                break;
            }
            delivered.extend(read.data);
        }
        if delivered.len() == data.len() {
            break;
        }
        now += 50_000;
    }

    assert_eq!(delivered, data);
    assert!(left.stats().packets_lost >= 2);
    assert!(left.stats().retransmitted_stream_bytes >= 256);
}
