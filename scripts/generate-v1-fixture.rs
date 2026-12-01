use std::fs;
use streambraid::codec::{Frame, Packet, PacketHeader, StreamFrame};

fn main() {
    let packet = Packet {
        header: PacketHeader {
            version: 1,
            connection_id: 37,
            packet_number: 9,
        },
        frames: vec![
            Frame::OpenStream { stream_id: 2 },
            Frame::Stream(StreamFrame {
                stream_id: 2,
                offset: 0,
                fin: true,
                data: b"legacy-stream".to_vec(),
            }),
        ],
    };
    fs::create_dir_all("fixtures").unwrap();
    fs::write("fixtures/v1-stream-packet.bin", packet.encode().unwrap()).unwrap();
}

