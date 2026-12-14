# postline

An original messaging system written in Rust, from scratch, with zero
external dependencies. postline gives you durable topics split into
partitions, producers that route by key hash or round-robin, consumer
groups with committed offsets and balanced partition assignment,
at-least-once delivery with redelivery backoff and a dead-letter
topic, time/size retention, key-based compaction, an administrative
command line, and a small client library.

Everything — storage format, wire protocol, routing, group
coordination — was designed for this project and is implemented with
the Rust standard library only (`std::net`, `std::thread`, `std::fs`).

## Quick start

Build:

```bash
cargo build --release
```

Start the server (defaults: `127.0.0.1:7373`, data in `./postline-data`):

```bash
./target/release/postline serve
```

In another terminal:

```bash
./target/release/postline create-topic orders --partitions 4
./target/release/postline produce orders --key order-42 "order created"
./target/release/postline produce orders --key order-42 "order paid"
./target/release/postline consume orders --group billing --max 10
./target/release/postline list-topics
./target/release/postline describe orders
./target/release/postline group-lag billing
./target/release/postline metrics
```

Produce many messages from standard input, one per line:

```bash
printf 'first\nsecond\nthird\n' | ./target/release/postline produce orders --stdin
```

## Concepts

- **Topic** — a named stream of messages, split into **partitions**.
  Each partition is an independent append-only log with its own
  offset sequence starting at 0.
- **Record** — one message: optional key, binary value, headers
  (name/value pairs), broker timestamp, offset.
- **Routing** — keyed messages go to `hash(key) % partitions`, so all
  messages with the same key land in the same partition in order.
  Keyless messages are spread round-robin. An explicit partition can
  always be requested.
- **Consumer group** — a set of members sharing the work of reading
  topics. Partitions are assigned deterministically and balanced
  across the members subscribed to each topic. When a member joins or
  leaves, assignments rebalance.
- **Committed offset** — the next offset a group will read from a
  partition. Offsets are persisted on disk and survive restarts.
- **Delivery** — fetching through a group registers each record as
  pending. Acknowledging commits past it. Rejecting schedules
  redelivery with exponential backoff; after the configured number
  of attempts the record is copied to a dead-letter topic named
  `<topic>.dead` with headers describing where it came from.
  Delivery is therefore **at-least-once**: consumers should tolerate
  seeing a record again after a failure.
- **Retention** — old segment files are deleted when they exceed the
  configured age or the partition exceeds its byte budget. The
  active segment is never deleted.
- **Compaction** — rewriting a partition keeping only the newest
  record per key (keyless records are always kept). Offsets of kept
  records do not change.

## Architecture

```text
            TCP, framed text protocol
  clients  --------------------------->  server (thread per connection)
                                              |
                                           broker core
                                    (topics, groups, deliveries)
                                              |
                              +---------------+---------------+
                              |               |               |
                        partition log   partition log   offsets file
                        (segments)      (segments)      (group commits)
```

Modules:

| Module | Responsibility |
| --- | --- |
| `broker` | Topics, groups, delivery tracking, command execution |
| `server` | TCP listener, connection threads, maintenance loop |
| `client` | Synchronous client, `Producer`, `Consumer` |
| `cli` | Command line interface |
| `protocol` | Text command language carried inside frames |
| `codec` | Binary framing, varints, base64, byte reader/writer |
| `record` | On-disk message format with checksum |
| `segment` | One append-only segment file plus sparse index |
| `partition_log` | Segment chain, retention, compaction |
| `topic` | Topic directory layout and metadata |
| `group` | Consumer groups, assignment, offset persistence |
| `delivery` | Retry policy, pending-delivery tracking |
| `routing` | Key hashing, partition choice, name validation |
| `retention` | Retention and compaction planning |
| `config` | Configuration file parsing and validation |
| `metrics` | Counters, gauges, latency buckets, rate meter |
| `crc` | CRC-32 and CRC-32C checksums |
| `timeutil` | Timestamps and calendar formatting |
| `error` | Shared error type |

### Storage layout

```text
<data-dir>/
  offsets.tsv                 committed group offsets
  topics/
    orders/
      topic.meta              partitions=<n>, created_ms=<ms>
      0/                      partition 0
        00000000000000000000.log
        00000000000000000000.index
        00000000000000000128.log
        00000000000000000128.index
      1/                      partition 1
        ...
```

Segment files are named after their base offset. Records inside a
segment are self-describing and checksummed; on startup each segment
is scanned and a partial or corrupt tail (for example after a power
loss mid-write) is truncated, so the log always recovers to the last
complete record. The `.index` sidecar stores sparse
offset-to-position entries so reads can seek instead of scanning.

### Record format

All integers little-endian:

```text
magic "PLR1" (4 bytes)
total_len u32        bytes after this field, checksum included
offset u64
timestamp_ms i64
key_len i32          -1 when the record has no key
key bytes
value_len u32
value bytes
header_count u16
headers              name_len u16, name, value_len u16, value, ...
crc32 u32            over everything before this field
```

### Wire protocol

Each connection exchanges binary frames:

```text
magic "PLN1" (4) | kind u8 | payload_len u32 LE | payload | crc32 u32 LE
```

Kind 1 is a request, kind 2 is a response. Payloads are UTF-8 text.
A request is one line of tab-separated fields; binary message values
travel base64-encoded. Commands:

```text
PING
CREATE_TOPIC    topic  partitions
DELETE_TOPIC    topic
LIST_TOPICS
DESCRIBE        topic
PRODUCE         topic  partition|-1  key-base64|-  value-base64  headers|-
FETCH           topic  partition  offset  max-records
FETCH_GROUP     group  member  topic  partition  max-records
COMMIT          group  topic  partition  offset
COMMITTED       group  topic  partition
LAG             group
JOIN            group  member  topic1,topic2
HEARTBEAT       group  member
LEAVE           group  member
ACK             group  topic  partition  offset
NACK            group  topic  partition  offset
METRICS
RETENTION_RUN
COMPACT         topic  partition
```

Headers are `name=value` pairs joined by `;`, or `-` when empty.
Responses start with `OK` or `ERR`; `ERR` is followed by a
machine-readable category and a human-readable message. Multi-row
responses put one row per line after the first line. Fetch rows are:

```text
offset <TAB> timestamp_ms <TAB> key-base64|- <TAB> value-base64 <TAB> headers
```

## Configuration

`postline serve --config postline.conf` reads a simple
`key = value` file (`#` starts a comment). Every key is optional;
defaults are shown in `postline.conf.example`. Highlights:

| Key | Default | Meaning |
| --- | --- | --- |
| `bind_addr` | `127.0.0.1:7373` | Listen address |
| `data_dir` | `postline-data` | Storage directory |
| `default_partitions` | `4` | Partitions for topics created without a count |
| `segment_max_bytes` | `64MiB` | Roll a segment past this size |
| `max_message_bytes` | `1MiB` | Reject larger messages |
| `max_connections` | `256` | Simultaneous client connections |
| `retention_ms` | `7d` | Delete segments older than this (`-1` keeps forever) |
| `retention_bytes` | `0` | Per-partition byte budget (`0` = unlimited) |
| `fsync_every_records` | `1` | Sync after this many appends (`0` = on roll/shutdown) |
| `max_delivery_attempts` | `5` | Attempts before dead-lettering |
| `redelivery_base_delay_ms` | `1000` | First redelivery delay, doubling each time |
| `group_session_timeout_ms` | `30000` | Evict silent group members after this |
| `log_level` | `info` | `error`, `warn`, `info`, `debug`, or `trace` |

Byte sizes accept `B`, `KiB`, `MiB`, `GiB`, `KB`, `MB`, `GB`
suffixes; durations accept `ms`, `s`, `m`, `h`, `d` suffixes.

## Client library

```rust
use postline::client::{Consumer, Producer};

fn main() -> postline::Result<()> {
    let mut producer = Producer::connect("127.0.0.1:7373", "orders")?;
    producer.send_keyed(b"order-42", b"order created")?;

    let mut consumer =
        Consumer::connect("127.0.0.1:7373", "billing", "member-1", &["orders"])?;
    for item in consumer.poll(100)? {
        println!(
            "{}[{}]@{} {}",
            item.topic,
            item.partition,
            item.record.offset,
            item.record.value_text().unwrap_or("<binary>")
        );
        consumer.ack(&item)?;
    }
    consumer.close()
}
```

## Durability notes

- Appends are written to the segment file immediately. With the
  default `fsync_every_records = 1`, each append is also synced to
  disk before the produce is acknowledged, which favors safety over
  throughput. Raise the value (or set `0`) for faster, weaker
  guarantees.
- Committed group offsets are written atomically (temporary file
  plus rename) on every commit.
- Recovery truncates incomplete tail records; complete records are
  never rewritten in place. Compaction writes a fresh segment set
  and swaps it in, preserving offsets.

## Limitations

- Single node: no replication or clustering. If the machine dies,
  the data directory is the system of record — back it up.
- One broker-wide lock serializes operations. That keeps the design
  simple and correct, and is plenty for moderate loads, but it is
  not a high-throughput design.
- Fetch is poll-based; there is no long-polling or push delivery.
- Redelivery timing is tracked in memory: after a restart, pending
  deliveries are forgotten and groups simply resume from their
  committed offsets (still at-least-once).
- Compaction and retention run on demand or on the maintenance
  timer; there is no incremental background compaction.
- The text protocol favors debuggability over wire efficiency;
  payloads grow by roughly one third due to base64.

## Ideas for further development

- Long-polling fetch so consumers wake up immediately on new data.
- Batched produce: many records in one request, one sync.
- Per-topic configuration overrides (retention, compaction on/off).
- Scheduled automatic compaction for keyed topics.
- A read-only replica that tails segment files from a primary.
- Metrics export over HTTP and a small status page.
- Client-side batching and compression in the producer.
- Exactly-once helpers: idempotent produce with producer sequences.

## Tests

```bash
cargo test
```

Unit tests live beside each module; `tests/integration.rs` runs the
real server and client over TCP, including a restart in the middle
of a produce/consume cycle.

## License

MIT. See `LICENSE`.
