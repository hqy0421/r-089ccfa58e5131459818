use std::collections::BTreeSet;
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use streambraid::session::{run_udp_client, run_udp_server, UdpScenario};

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("streambraid scenario failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> streambraid::Result<()> {
    let args: Vec<String> = env::args().collect();
    let mode = args.get(1).map(String::as_str).unwrap_or("help");
    match mode {
        "server" => {
            let bind = value(&args, "--bind")
                .unwrap_or_else(|| "127.0.0.1:47037".into())
                .parse::<SocketAddr>()
                .map_err(|error| streambraid::ProtocolError::Io(error.to_string()))?;
            let count = value(&args, "--streams")
                .and_then(|value| value.parse().ok())
                .unwrap_or(2);
            let capture = value(&args, "--capture").map(PathBuf::from);
            let result = run_udp_server(bind, 37, count, capture.as_deref())?;
            println!(
                "server complete streams={} packets_sent={}",
                result.streams.len(),
                result.server_packets_sent
            );
        }
        "client" => {
            let server = value(&args, "--server")
                .unwrap_or_else(|| "127.0.0.1:47037".into())
                .parse::<SocketAddr>()
                .map_err(|error| streambraid::ProtocolError::Io(error.to_string()))?;
            let capture = value(&args, "--capture").map(PathBuf::from);
            let drop_client_packets = value(&args, "--drop")
                .unwrap_or_default()
                .split(',')
                .filter(|value| !value.is_empty())
                .filter_map(|value| value.parse().ok())
                .collect::<BTreeSet<_>>();
            let streams = values(&args, "--data")
                .into_iter()
                .map(String::into_bytes)
                .collect::<Vec<_>>();
            let streams = if streams.is_empty() {
                vec![b"alpha-stream".to_vec(), b"beta-stream".to_vec()]
            } else {
                streams
            };
            let result = run_udp_client(
                server,
                UdpScenario {
                    connection_id: 37,
                    streams,
                    drop_client_packets,
                    timeout: Duration::from_secs(5),
                },
                capture.as_deref(),
            )?;
            println!(
                "client complete streams={} packets_sent={} dropped={}",
                result.streams.len(),
                result.client_packets_sent,
                result.intentionally_dropped
            );
        }
        _ => {
            println!(
                "usage:\n  streambraid-scenario server [--bind ADDR] [--streams N] [--capture FILE]\n  streambraid-scenario client [--server ADDR] [--data TEXT ...] [--drop N,N] [--capture FILE]"
            );
        }
    }
    Ok(())
}

fn value(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].clone())
}

fn values(args: &[String], flag: &str) -> Vec<String> {
    args.windows(2)
        .filter(|pair| pair[0] == flag)
        .map(|pair| pair[1].clone())
        .collect()
}

