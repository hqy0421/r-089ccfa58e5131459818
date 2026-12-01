use crate::error::{ProtocolError, Result};
use crate::session::capture::{CaptureDirection, CaptureRecord, CaptureWriter};
use crate::session::{Connection, SessionConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, UdpSocket};
use std::path::Path;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct UdpScenario {
    pub connection_id: u64,
    pub streams: Vec<Vec<u8>>,
    /// Outbound packet numbers intentionally discarded by the client proxy.
    pub drop_client_packets: BTreeSet<u64>,
    pub timeout: Duration,
}

impl UdpScenario {
    pub fn reliable(connection_id: u64, streams: Vec<Vec<u8>>) -> Self {
        Self {
            connection_id,
            streams,
            drop_client_packets: BTreeSet::new(),
            timeout: Duration::from_secs(3),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UdpScenarioResult {
    pub streams: BTreeMap<u64, Vec<u8>>,
    pub client_packets_sent: u64,
    pub server_packets_sent: u64,
    pub intentionally_dropped: u64,
}

/// Runs a server for one connection.  The server echoes each completed stream
/// on a new stream whose id is the original id plus one thousand.  This entry
/// uses a real UDP socket and is suitable for external process demonstrations.
pub fn run_udp_server(
    bind: SocketAddr,
    connection_id: u64,
    expected_streams: usize,
    capture_path: Option<&Path>,
) -> Result<UdpScenarioResult> {
    let socket = UdpSocket::bind(bind)?;
    socket.set_read_timeout(Some(Duration::from_millis(20)))?;
    let started = Instant::now();
    let mut connection = Connection::new(connection_id, SessionConfig::default());
    let mut peer = None;
    let mut received = BTreeMap::<u64, Vec<u8>>::new();
    let mut echoed = BTreeSet::new();
    let mut capture = match capture_path {
        Some(path) => Some(CaptureWriter::create(path)?),
        None => None,
    };
    let mut server_packets_sent = 0_u64;

    while started.elapsed() < Duration::from_secs(10) {
        let mut buffer = [0_u8; 1500];
        match socket.recv_from(&mut buffer) {
            Ok((length, from)) => {
                peer = Some(from);
                let now = elapsed_micros(started);
                if let Some(writer) = capture.as_mut() {
                    writer.append(&CaptureRecord {
                        timestamp_micros: now,
                        direction: CaptureDirection::Received,
                        datagram: buffer[..length].to_vec(),
                    })?;
                }
                connection.receive_datagram(&buffer[..length], now)?;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => return Err(error.into()),
        }

        for stream_id in connection.stream_ids() {
            loop {
                match connection.read_stream(stream_id, 4096) {
                    Ok(read) => {
                        let empty = read.data.is_empty();
                        if !empty {
                            received.entry(stream_id).or_default().extend(read.data);
                        }
                        if read.finished && echoed.insert(stream_id) {
                            let echo_id = stream_id + 1000;
                            let data = received.get(&stream_id).cloned().unwrap_or_default();
                            connection.write_stream(echo_id, &data)?;
                            connection.finish_stream(echo_id)?;
                        }
                        if empty {
                            break;
                        }
                    }
                    Err(ProtocolError::StreamReset { .. }) => break,
                    Err(error) => return Err(error),
                }
            }
        }

        let now = elapsed_micros(started);
        while let Some(datagram) = connection.poll_transmit(now)? {
            let Some(peer) = peer else { break };
            socket.send_to(&datagram, peer)?;
            server_packets_sent += 1;
            if let Some(writer) = capture.as_mut() {
                writer.append(&CaptureRecord {
                    timestamp_micros: now,
                    direction: CaptureDirection::Sent,
                    datagram,
                })?;
            }
        }
        if echoed.len() >= expected_streams && connection.in_flight_packets() == 0 {
            // Give the client a short window to acknowledge the final echo.
            std::thread::sleep(Duration::from_millis(20));
            break;
        }
    }
    if echoed.len() < expected_streams {
        return Err(ProtocolError::Io(format!(
            "server timed out after completing {} of {expected_streams} streams",
            echoed.len()
        )));
    }
    if let Some(writer) = capture.as_mut() {
        writer.flush()?;
    }
    Ok(UdpScenarioResult {
        streams: received,
        client_packets_sent: 0,
        server_packets_sent,
        intentionally_dropped: 0,
    })
}

pub fn run_udp_client(
    server: SocketAddr,
    scenario: UdpScenario,
    capture_path: Option<&Path>,
) -> Result<UdpScenarioResult> {
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    socket.connect(server)?;
    socket.set_read_timeout(Some(Duration::from_millis(10)))?;
    let started = Instant::now();
    let mut connection = Connection::new(scenario.connection_id, SessionConfig::default());
    let mut expected = BTreeMap::new();
    for data in &scenario.streams {
        let stream_id = connection.open_stream()?;
        connection.write_stream(stream_id, data)?;
        connection.finish_stream(stream_id)?;
        expected.insert(stream_id + 1000, data.clone());
    }
    let mut echoed = BTreeMap::<u64, Vec<u8>>::new();
    let mut capture = match capture_path {
        Some(path) => Some(CaptureWriter::create(path)?),
        None => None,
    };
    let mut client_packets_sent = 0_u64;
    let mut intentionally_dropped = 0_u64;

    while started.elapsed() < scenario.timeout {
        let now = elapsed_micros(started);
        while let Some(datagram) = connection.poll_transmit(now)? {
            let packet_number = crate::codec::Packet::decode(&datagram)?.header.packet_number;
            client_packets_sent += 1;
            if scenario.drop_client_packets.contains(&packet_number) {
                intentionally_dropped += 1;
                if let Some(writer) = capture.as_mut() {
                    writer.append(&CaptureRecord {
                        timestamp_micros: now,
                        direction: CaptureDirection::Dropped,
                        datagram,
                    })?;
                }
            } else {
                socket.send(&datagram)?;
                if let Some(writer) = capture.as_mut() {
                    writer.append(&CaptureRecord {
                        timestamp_micros: now,
                        direction: CaptureDirection::Sent,
                        datagram,
                    })?;
                }
            }
        }

        let mut buffer = [0_u8; 1500];
        match socket.recv(&mut buffer) {
            Ok(length) => {
                let now = elapsed_micros(started);
                if let Some(writer) = capture.as_mut() {
                    writer.append(&CaptureRecord {
                        timestamp_micros: now,
                        direction: CaptureDirection::Received,
                        datagram: buffer[..length].to_vec(),
                    })?;
                }
                connection.receive_datagram(&buffer[..length], now)?;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => return Err(error.into()),
        }
        for stream_id in expected.keys().copied().collect::<Vec<_>>() {
            let read = connection.read_stream(stream_id, 4096)?;
            echoed.entry(stream_id).or_default().extend(read.data);
        }
        if expected
            .iter()
            .all(|(stream_id, data)| echoed.get(stream_id) == Some(data))
        {
            if let Some(writer) = capture.as_mut() {
                writer.flush()?;
            }
            return Ok(UdpScenarioResult {
                streams: echoed,
                client_packets_sent,
                server_packets_sent: 0,
                intentionally_dropped,
            });
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Err(ProtocolError::Io(format!(
        "client timed out with {}/{} echoed streams",
        echoed
            .iter()
            .filter(|(id, data)| expected.get(id) == Some(data))
            .count(),
        expected.len()
    )))
}

fn elapsed_micros(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

