# postline

An original partitioned messaging system written from scratch in Rust with zero external dependencies (standard library only).

## Features

- **Topics & Partitions**: Durable append-only segment logs with sparse `.index` files and CRC-32/CRC-32C checksums.
- **Routing & Consumer Groups**: Key-hash or round-robin partitioning, deterministic balanced group assignment, and atomic committed offset persistence.
- **Delivery & Retention**: At-least-once delivery with exponential backoff, dead-letter topics (`<topic>.dead`), time/size retention, and key-based compaction.
- **Protocol, CLI & Client**: Framed TCP protocol, `postline` CLI, `Producer`/`Consumer` Rust client library, and built-in metrics.

## Quick Start

```bash
cargo build --release
./target/release/postline serve
```

In another terminal:

```bash
./target/release/postline create-topic orders --partitions 4
./target/release/postline produce orders --key order-42 "order created"
./target/release/postline consume orders --group billing --max 10
./target/release/postline list-topics
./target/release/postline metrics
```

## Configuration

`postline serve --config postline.conf` reads a `key = value` configuration file (all keys optional; see `postline.conf.example` for defaults such as `bind_addr = 127.0.0.1:7373` and `data_dir = postline-data`).

## Client Library

```rust
use postline::client::{Consumer, Producer};

fn main() -> postline::Result<()> {
    let mut producer = Producer::connect("127.0.0.1:7373", "orders")?;
    producer.send_keyed(b"order-42", b"order created")?;

    let mut consumer = Consumer::connect("127.0.0.1:7373", "billing", "member-1", &["orders"])?;
    for item in consumer.poll(100)? {
        consumer.ack(&item)?;
    }
    consumer.close()
}
```

## Tests

```bash
cargo test
```
