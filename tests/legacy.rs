use std::fs;
use std::path::PathBuf;
use streambraid::codec::{Frame, Packet};

#[test]
fn reads_real_v1_packet_fixture() {
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join("v1-stream-packet.hex");
    let text = fs::read_to_string(fixture).unwrap();
    let bytes = decode_hex(text.trim());
    let packet = Packet::decode(&bytes).unwrap();
    assert_eq!(packet.header.version, 1);
    assert_eq!(packet.header.connection_id, 37);
    assert_eq!(packet.header.packet_number, 9);
    assert!(matches!(packet.frames.first(), Some(Frame::OpenStream { stream_id: 2 })));
}

fn decode_hex(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    text.as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let pair = std::str::from_utf8(pair).unwrap();
            u8::from_str_radix(pair, 16).unwrap()
        })
        .collect()
}

