use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use streambraid::session::CaptureReader;

fn main() -> ExitCode {
    let Some(path) = env::args().nth(1).map(PathBuf::from) else {
        eprintln!("usage: streambraid-capture CAPTURE.bin");
        return ExitCode::FAILURE;
    };
    match CaptureReader::open(path) {
        Ok(capture) => {
            for (index, record) in capture.records().iter().enumerate() {
                match record.decode_packet() {
                    Ok(packet) => println!(
                        "{index:04} t={} dir={:?} pn={} version={} frames={} bytes={}",
                        record.timestamp_micros,
                        record.direction,
                        packet.header.packet_number,
                        packet.header.version,
                        packet.frames.len(),
                        record.datagram.len()
                    ),
                    Err(error) => println!(
                        "{index:04} t={} dir={:?} undecodable={} bytes={}",
                        record.timestamp_micros,
                        record.direction,
                        error,
                        record.datagram.len()
                    ),
                }
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("capture read failed: {error}");
            ExitCode::FAILURE
        }
    }
}

