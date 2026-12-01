use std::collections::VecDeque;
use streambraid::codec::Packet;
use streambraid::session::{Connection, ConnectionState, SessionConfig};
use streambraid::ProtocolError;

fn transfer_with_drop(
    left: &mut Connection,
    right: &mut Connection,
    drop_packet: u64,
) {
    let mut left_to_right = VecDeque::new();
    let mut right_to_left = VecDeque::new();
    let mut now = 0_u64;
    for _ in 0..500 {
        if let Some(datagram) = left.poll_transmit(now).unwrap() {
            let packet = Packet::decode(&datagram).unwrap();
            if packet.header.packet_number != drop_packet {
                left_to_right.push_back(datagram);
            }
        }
        if let Some(datagram) = right.poll_transmit(now + 1_000).unwrap() {
            right_to_left.push_back(datagram);
        }
        if let Some(datagram) = left_to_right.pop_front() {
            right.receive_datagram(&datagram, now + 2_000).unwrap();
        }
        if let Some(datagram) = right_to_left.pop_front() {
            left.receive_datagram(&datagram, now + 3_000).unwrap();
        }
        now += 100_000;
    }
}

#[test]
fn loss_recovers_only_missing_stream_interval() {
    let config = SessionConfig::default();
    let mut left = Connection::new(37, config.clone());
    let mut right = Connection::new(37, config);
    let stream = left.open_stream().unwrap();
    let data = vec![0x5a; 3_000];
    left.write_stream(stream, &data).unwrap();
    left.finish_stream(stream).unwrap();
    transfer_with_drop(&mut left, &mut right, 1);
    let mut delivered = Vec::new();
    loop {
        let read = right.read_stream(stream, 512).unwrap();
        delivered.extend(read.data);
        if read.finished || delivered.len() == data.len() {
            break;
        }
        if delivered.is_empty() {
            break;
        }
    }
    assert_eq!(delivered, data);
    assert!(left.stats().packets_lost >= 1);
    assert!(left.stats().retransmitted_stream_bytes > 0);
}

#[test]
fn stream_flow_violation_does_not_turn_into_silent_truncation() {
    let mut config = SessionConfig::default();
    config.stream_receive_window = 4;
    let mut receiver = Connection::new(7, config);
    let packet = streambraid::codec::Packet::new(
        7,
        0,
        vec![streambraid::codec::Frame::Stream(
            streambraid::codec::StreamFrame {
                stream_id: 0,
                offset: 0,
                fin: false,
                data: b"12345".to_vec(),
            },
        )],
    )
    .encode()
    .unwrap();
    assert!(matches!(
        receiver.receive_datagram(&packet, 0),
        Err(ProtocolError::FlowControl {
            scope: "stream receive",
            ..
        })
    ));
}

#[test]
fn connection_close_is_visible_and_terminal() {
    let config = SessionConfig::default();
    let mut left = Connection::new(5, config.clone());
    let mut right = Connection::new(5, config);
    left.close(77, "done");
    let datagram = left.poll_transmit(0).unwrap().unwrap();
    right.receive_datagram(&datagram, 1).unwrap();
    assert_eq!(
        right.state(),
        &ConnectionState::Closed {
            code: 77,
            reason: "done".into()
        }
    );
    assert!(matches!(
        right.open_stream(),
        Err(ProtocolError::ConnectionClosed { code: 77, .. })
    ));
}

