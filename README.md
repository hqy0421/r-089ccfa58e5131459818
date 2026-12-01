# StreamBraid

StreamBraid is a dependency-free Rust transport for applications that own both ends of a loopback UDP link. One connection carries independent ordered byte streams, acknowledges packet-number ranges, retransmits only missing stream intervals, enforces connection and stream credit separately, and lets either stream direction finish or reset without closing the connection.

The code is split by production responsibility:

- `codec` owns the versioned packet and frame representation;
- `ranges` owns canonical interval sets and packet acknowledgement history;
- `flow` owns transactional send reservations and unique-byte receive credit;
- `loss` owns RTT, packet loss, probe deadlines and sent-frame evidence;
- `stream` owns ordered send/receive bytes and independent direction states;
- `session` composes those contracts, provides real UDP drivers and writes binary captures.

## Build and test

Rust 1.85 or newer is sufficient. The project has no crates.io dependencies.

```bash
cargo test --all-targets
cargo build --release
```

## Real UDP demonstration

Start the server in one process, then the client in another:

```bash
cargo run --bin streambraid-scenario -- server --bind 127.0.0.1:47037 --streams 2 --capture server.bin
cargo run --bin streambraid-scenario -- client --server 127.0.0.1:47037 --data alpha --data beta --capture client.bin
cargo run --bin streambraid-capture -- client.bin
```

The client accepts `--drop 1,3` to discard selected outbound packet numbers. The loss timer later retransmits the missing stream intervals without spending new flow-control credit. Captures retain the exact v1/v2 datagrams and direction (`Sent`, `Received`, or `Dropped`).

## Compatibility and failure controls

`fixtures/v1-stream-packet.hex` stores the exact bytes of a real legacy packet generated through the production v1 encoder; the compatibility test decodes those bytes with the normal packet decoder. Version two length-prefixes every frame so unknown or malformed boundaries cannot consume the following control frame. The test suite also exposes deterministic loss, duplicate overlap, conflicting overlap, flow-limit, half-close, reset and connection-close paths.

The transport is intentionally scoped to a private loopback product. It is not a secure Internet protocol: it has no cryptographic authentication, congestion controller, path MTU discovery or NAT traversal.

