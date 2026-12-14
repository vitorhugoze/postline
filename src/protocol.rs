//! The postline wire protocol: text commands inside binary frames.
//!
//! Each TCP connection exchanges frames (see [`crate::codec`]). Frame
//! kind 1 carries a request, kind 2 carries a response. The payload of
//! both is UTF-8 text. A request is one line of tab-separated fields;
//! the first field is the command name. Binary message payloads travel
//! base64-encoded so the text layer stays simple and debuggable with
//! ordinary tools.
//!
//! Commands (fields after the name):
//!
//! ```text
//! PING
//! CREATE_TOPIC    topic  partitions
//! DELETE_TOPIC    topic
//! LIST_TOPICS
//! DESCRIBE        topic
//! PRODUCE         topic  partition|-1  key-base64|-  value-base64  headers|-
//! FETCH           topic  partition  offset  max-records
//! FETCH_GROUP     group  member  topic  partition  max-records
//! COMMIT          group  topic  partition  offset
//! COMMITTED       group  topic  partition
//! LAG             group
//! JOIN            group  member  topic1,topic2
//! HEARTBEAT       group  member
//! LEAVE           group  member
//! ACK             group  topic  partition  offset
//! NACK            group  topic  partition  offset
//! METRICS
//! RETENTION_RUN
//! COMPACT         topic  partition
//! ```
//!
//! Headers are encoded as `name=value` pairs joined by `;`, or `-`
//! when there are none. Header names and values must not contain tab,
//! newline, `;` or `=` characters.
//!
//! Responses start with `OK` or `ERR`. `ERR` is followed by a tab, a
//! machine-readable category, a tab, and a human-readable message.
//! Successful multi-row responses put one row per line after the
//! first `OK` line.

use crate::codec::{base64_decode, base64_encode};
use crate::error::{PostlineError, Result};
use crate::record::{validate_header_name, Header, MessageRecord};

/// Frame kind for requests.
pub const FRAME_KIND_REQUEST: u8 = 1;
/// Frame kind for responses.
pub const FRAME_KIND_RESPONSE: u8 = 2;

/// Placeholder for an absent optional field.
pub const ABSENT: &str = "-";

/// A parsed protocol command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Liveness check.
    Ping,
    /// Create a topic with the given partition count.
    CreateTopic {
        /// Topic name.
        topic: String,
        /// Partition count (0 = broker default).
        partitions: u32,
    },
    /// Delete a topic and all of its data.
    DeleteTopic {
        /// Topic name.
        topic: String,
    },
    /// List all topics.
    ListTopics,
    /// Describe one topic and its partitions.
    Describe {
        /// Topic name.
        topic: String,
    },
    /// Publish one message.
    Produce {
        /// Topic name.
        topic: String,
        /// Explicit partition, or None for key-hash / round-robin.
        partition: Option<u32>,
        /// Optional routing key.
        key: Option<Vec<u8>>,
        /// Message payload.
        value: Vec<u8>,
        /// Message headers.
        headers: Vec<Header>,
    },
    /// Fetch records from an explicit offset.
    Fetch {
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
        /// Start offset.
        offset: u64,
        /// Maximum records to return.
        max_records: usize,
    },
    /// Fetch records for a consumer group from its committed offset.
    FetchGroup {
        /// Consumer group id.
        group: String,
        /// Member id inside the group.
        member: String,
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
        /// Maximum records to return.
        max_records: usize,
    },
    /// Commit a consumed offset for a group.
    Commit {
        /// Consumer group id.
        group: String,
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
        /// Next offset to consume (one past the last processed).
        offset: u64,
    },
    /// Ask for a group's committed offset.
    Committed {
        /// Consumer group id.
        group: String,
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
    },
    /// Ask for a group's lag across its topics.
    Lag {
        /// Consumer group id.
        group: String,
    },
    /// Join a consumer group with a subscription.
    Join {
        /// Consumer group id.
        group: String,
        /// Member id inside the group.
        member: String,
        /// Subscribed topic names.
        topics: Vec<String>,
    },
    /// Keep a group membership alive.
    Heartbeat {
        /// Consumer group id.
        group: String,
        /// Member id inside the group.
        member: String,
    },
    /// Leave a consumer group.
    Leave {
        /// Consumer group id.
        group: String,
        /// Member id inside the group.
        member: String,
    },
    /// Acknowledge successful processing of one record.
    Ack {
        /// Consumer group id.
        group: String,
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
        /// Offset that was processed.
        offset: u64,
    },
    /// Reject one record, scheduling redelivery or dead-lettering.
    Nack {
        /// Consumer group id.
        group: String,
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
        /// Offset that failed processing.
        offset: u64,
    },
    /// Broker metrics snapshot.
    Metrics,
    /// Run one retention pass over all topics.
    RetentionRun,
    /// Compact one partition, keeping the newest record per key.
    Compact {
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
    },
}

impl Command {
    /// Uppercase command name as it appears on the wire.
    pub fn name(&self) -> &'static str {
        match self {
            Command::Ping => "PING",
            Command::CreateTopic { .. } => "CREATE_TOPIC",
            Command::DeleteTopic { .. } => "DELETE_TOPIC",
            Command::ListTopics => "LIST_TOPICS",
            Command::Describe { .. } => "DESCRIBE",
            Command::Produce { .. } => "PRODUCE",
            Command::Fetch { .. } => "FETCH",
            Command::FetchGroup { .. } => "FETCH_GROUP",
            Command::Commit { .. } => "COMMIT",
            Command::Committed { .. } => "COMMITTED",
            Command::Lag { .. } => "LAG",
            Command::Join { .. } => "JOIN",
            Command::Heartbeat { .. } => "HEARTBEAT",
            Command::Leave { .. } => "LEAVE",
            Command::Ack { .. } => "ACK",
            Command::Nack { .. } => "NACK",
            Command::Metrics => "METRICS",
            Command::RetentionRun => "RETENTION_RUN",
            Command::Compact { .. } => "COMPACT",
        }
    }

    /// Encode the command as one protocol line (without trailing newline).
    pub fn encode(&self) -> String {
        match self {
            Command::Ping => "PING".to_string(),
            Command::CreateTopic { topic, partitions } => {
                format!("CREATE_TOPIC\t{topic}\t{partitions}")
            }
            Command::DeleteTopic { topic } => format!("DELETE_TOPIC\t{topic}"),
            Command::ListTopics => "LIST_TOPICS".to_string(),
            Command::Describe { topic } => format!("DESCRIBE\t{topic}"),
            Command::Produce {
                topic,
                partition,
                key,
                value,
                headers,
            } => {
                let partition_text = match partition {
                    Some(p) => p.to_string(),
                    None => "-1".to_string(),
                };
                let key_text = match key {
                    Some(bytes) => base64_encode(bytes),
                    None => ABSENT.to_string(),
                };
                format!(
                    "PRODUCE\t{topic}\t{partition_text}\t{key_text}\t{}\t{}",
                    base64_encode(value),
                    encode_headers(headers)
                )
            }
            Command::Fetch {
                topic,
                partition,
                offset,
                max_records,
            } => format!("FETCH\t{topic}\t{partition}\t{offset}\t{max_records}"),
            Command::FetchGroup {
                group,
                member,
                topic,
                partition,
                max_records,
            } => format!(
                "FETCH_GROUP\t{group}\t{member}\t{topic}\t{partition}\t{max_records}"
            ),
            Command::Commit {
                group,
                topic,
                partition,
                offset,
            } => format!("COMMIT\t{group}\t{topic}\t{partition}\t{offset}"),
            Command::Committed {
                group,
                topic,
                partition,
            } => format!("COMMITTED\t{group}\t{topic}\t{partition}"),
            Command::Lag { group } => format!("LAG\t{group}"),
            Command::Join {
                group,
                member,
                topics,
            } => format!("JOIN\t{group}\t{member}\t{}", topics.join(",")),
            Command::Heartbeat { group, member } => {
                format!("HEARTBEAT\t{group}\t{member}")
            }
            Command::Leave { group, member } => format!("LEAVE\t{group}\t{member}"),
            Command::Ack {
                group,
                topic,
                partition,
                offset,
            } => format!("ACK\t{group}\t{topic}\t{partition}\t{offset}"),
            Command::Nack {
                group,
                topic,
                partition,
                offset,
            } => format!("NACK\t{group}\t{topic}\t{partition}\t{offset}"),
            Command::Metrics => "METRICS".to_string(),
            Command::RetentionRun => "RETENTION_RUN".to_string(),
            Command::Compact { topic, partition } => {
                format!("COMPACT\t{topic}\t{partition}")
            }
        }
    }

    /// Parse one protocol line into a command.
    pub fn parse(line: &str) -> Result<Command> {
        let line = line.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            return Err(PostlineError::protocol("empty command line"));
        }
        let fields: Vec<&str> = line.split('\t').collect();
        let name = fields[0];
        let args = &fields[1..];
        match name {
            "PING" => {
                expect_args(name, args, 0)?;
                Ok(Command::Ping)
            }
            "CREATE_TOPIC" => {
                expect_args(name, args, 2)?;
                Ok(Command::CreateTopic {
                    topic: args[0].to_string(),
                    partitions: parse_u32(args[1], "partitions")?,
                })
            }
            "DELETE_TOPIC" => {
                expect_args(name, args, 1)?;
                Ok(Command::DeleteTopic {
                    topic: args[0].to_string(),
                })
            }
            "LIST_TOPICS" => {
                expect_args(name, args, 0)?;
                Ok(Command::ListTopics)
            }
            "DESCRIBE" => {
                expect_args(name, args, 1)?;
                Ok(Command::Describe {
                    topic: args[0].to_string(),
                })
            }
            "PRODUCE" => {
                expect_args(name, args, 5)?;
                let partition = parse_partition_choice(args[1])?;
                let key = parse_optional_bytes(args[2])?;
                let value = base64_decode(args[3])
                    .map_err(|err| PostlineError::protocol(format!("bad value: {err}")))?;
                let headers = parse_headers(args[4])?;
                Ok(Command::Produce {
                    topic: args[0].to_string(),
                    partition,
                    key,
                    value,
                    headers,
                })
            }
            "FETCH" => {
                expect_args(name, args, 4)?;
                Ok(Command::Fetch {
                    topic: args[0].to_string(),
                    partition: parse_u32(args[1], "partition")?,
                    offset: parse_u64(args[2], "offset")?,
                    max_records: parse_usize(args[3], "max_records")?,
                })
            }
            "FETCH_GROUP" => {
                expect_args(name, args, 5)?;
                Ok(Command::FetchGroup {
                    group: args[0].to_string(),
                    member: args[1].to_string(),
                    topic: args[2].to_string(),
                    partition: parse_u32(args[3], "partition")?,
                    max_records: parse_usize(args[4], "max_records")?,
                })
            }
            "COMMIT" => {
                expect_args(name, args, 4)?;
                Ok(Command::Commit {
                    group: args[0].to_string(),
                    topic: args[1].to_string(),
                    partition: parse_u32(args[2], "partition")?,
                    offset: parse_u64(args[3], "offset")?,
                })
            }
            "COMMITTED" => {
                expect_args(name, args, 3)?;
                Ok(Command::Committed {
                    group: args[0].to_string(),
                    topic: args[1].to_string(),
                    partition: parse_u32(args[2], "partition")?,
                })
            }
            "LAG" => {
                expect_args(name, args, 1)?;
                Ok(Command::Lag {
                    group: args[0].to_string(),
                })
            }
            "JOIN" => {
                expect_args(name, args, 3)?;
                let topics: Vec<String> = args[2]
                    .split(',')
                    .map(|topic| topic.trim().to_string())
                    .filter(|topic| !topic.is_empty())
                    .collect();
                if topics.is_empty() {
                    return Err(PostlineError::protocol(
                        "JOIN needs at least one topic",
                    ));
                }
                Ok(Command::Join {
                    group: args[0].to_string(),
                    member: args[1].to_string(),
                    topics,
                })
            }
            "HEARTBEAT" => {
                expect_args(name, args, 2)?;
                Ok(Command::Heartbeat {
                    group: args[0].to_string(),
                    member: args[1].to_string(),
                })
            }
            "LEAVE" => {
                expect_args(name, args, 2)?;
                Ok(Command::Leave {
                    group: args[0].to_string(),
                    member: args[1].to_string(),
                })
            }
            "ACK" | "NACK" => {
                expect_args(name, args, 4)?;
                let group = args[0].to_string();
                let topic = args[1].to_string();
                let partition = parse_u32(args[2], "partition")?;
                let offset = parse_u64(args[3], "offset")?;
                if name == "ACK" {
                    Ok(Command::Ack {
                        group,
                        topic,
                        partition,
                        offset,
                    })
                } else {
                    Ok(Command::Nack {
                        group,
                        topic,
                        partition,
                        offset,
                    })
                }
            }
            "METRICS" => {
                expect_args(name, args, 0)?;
                Ok(Command::Metrics)
            }
            "RETENTION_RUN" => {
                expect_args(name, args, 0)?;
                Ok(Command::RetentionRun)
            }
            "COMPACT" => {
                expect_args(name, args, 2)?;
                Ok(Command::Compact {
                    topic: args[0].to_string(),
                    partition: parse_u32(args[1], "partition")?,
                })
            }
            other => Err(PostlineError::protocol(format!(
                "unknown command: {other}"
            ))),
        }
    }
}

fn expect_args(name: &str, args: &[&str], expected: usize) -> Result<()> {
    if args.len() != expected {
        return Err(PostlineError::protocol(format!(
            "{name} expects {expected} fields, got {}",
            args.len()
        )));
    }
    Ok(())
}

fn parse_u32(text: &str, field: &str) -> Result<u32> {
    text.parse::<u32>().map_err(|_| {
        PostlineError::protocol(format!("field {field} is not a valid number: {text}"))
    })
}

fn parse_u64(text: &str, field: &str) -> Result<u64> {
    text.parse::<u64>().map_err(|_| {
        PostlineError::protocol(format!("field {field} is not a valid number: {text}"))
    })
}

fn parse_usize(text: &str, field: &str) -> Result<usize> {
    text.parse::<usize>().map_err(|_| {
        PostlineError::protocol(format!("field {field} is not a valid number: {text}"))
    })
}

fn parse_partition_choice(text: &str) -> Result<Option<u32>> {
    if text == "-1" {
        return Ok(None);
    }
    Ok(Some(parse_u32(text, "partition")?))
}

fn parse_optional_bytes(text: &str) -> Result<Option<Vec<u8>>> {
    if text == ABSENT {
        return Ok(None);
    }
    base64_decode(text)
        .map(Some)
        .map_err(|err| PostlineError::protocol(format!("bad base64 field: {err}")))
}

/// Encode headers as `name=value;name=value`, or `-` when empty.
pub fn encode_headers(headers: &[Header]) -> String {
    if headers.is_empty() {
        return ABSENT.to_string();
    }
    headers
        .iter()
        .map(|header| format!("{}={}", header.name, header.value))
        .collect::<Vec<_>>()
        .join(";")
}

/// Parse the header field produced by [`encode_headers`].
pub fn parse_headers(text: &str) -> Result<Vec<Header>> {
    if text == ABSENT || text.is_empty() {
        return Ok(Vec::new());
    }
    let mut headers = Vec::new();
    for pair in text.split(';') {
        let (name, value) = pair.split_once('=').ok_or_else(|| {
            PostlineError::protocol(format!("malformed header pair: {pair}"))
        })?;
        if !validate_header_name(name) {
            return Err(PostlineError::protocol(format!(
                "invalid header name: {name}"
            )));
        }
        if value.contains(['\t', '\n', '\r', ';']) {
            return Err(PostlineError::protocol(
                "header value contains a forbidden character",
            ));
        }
        headers.push(Header::new(name, value));
    }
    Ok(headers)
}

/// Encode one record as a fetch-response row:
/// `offset \t timestamp_ms \t key-base64|- \t value-base64 \t headers`.
pub fn encode_record_row(record: &MessageRecord) -> String {
    let key_text = match &record.key {
        Some(bytes) => base64_encode(bytes),
        None => ABSENT.to_string(),
    };
    format!(
        "{}\t{}\t{}\t{}\t{}",
        record.offset,
        record.timestamp_ms,
        key_text,
        base64_encode(&record.value),
        encode_headers(&record.headers)
    )
}

/// Parse one fetch-response row back into a record.
pub fn parse_record_row(line: &str) -> Result<MessageRecord> {
    let fields: Vec<&str> = line.split('\t').collect();
    if fields.len() != 5 {
        return Err(PostlineError::protocol(format!(
            "record row expects 5 fields, got {}",
            fields.len()
        )));
    }
    let offset = parse_u64(fields[0], "offset")?;
    let timestamp_ms = fields[1].parse::<i64>().map_err(|_| {
        PostlineError::protocol(format!("bad timestamp: {}", fields[1]))
    })?;
    let key = parse_optional_bytes(fields[2])?;
    let value = base64_decode(fields[3])
        .map_err(|err| PostlineError::protocol(format!("bad value: {err}")))?;
    let headers = parse_headers(fields[4])?;
    Ok(MessageRecord {
        offset,
        timestamp_ms,
        key,
        value,
        headers,
    })
}

/// Build an `OK` response payload from a first line and optional rows.
pub fn ok_response(first_line: &str, rows: &[String]) -> String {
    let mut out = String::from("OK");
    if !first_line.is_empty() {
        out.push('\t');
        out.push_str(first_line);
    }
    for row in rows {
        out.push('\n');
        out.push_str(row);
    }
    out
}

/// Build an `ERR` response payload from an error.
pub fn err_response(error: &PostlineError) -> String {
    let message = error.to_string().replace(['\t', '\n', '\r'], " ");
    format!("ERR\t{}\t{}", error.category(), message)
}

/// A parsed response payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// True for `OK`, false for `ERR`.
    pub ok: bool,
    /// Fields on the first line after the `OK`/`ERR` marker.
    pub fields: Vec<String>,
    /// Remaining lines, verbatim.
    pub rows: Vec<String>,
}

impl Response {
    /// Parse a response payload.
    pub fn parse(payload: &str) -> Result<Response> {
        let mut lines = payload.lines();
        let first = lines
            .next()
            .ok_or_else(|| PostlineError::protocol("empty response"))?;
        let mut parts = first.split('\t');
        let marker = parts.next().unwrap_or("");
        let ok = match marker {
            "OK" => true,
            "ERR" => false,
            other => {
                return Err(PostlineError::protocol(format!(
                    "response must start with OK or ERR, got: {other}"
                )))
            }
        };
        Ok(Response {
            ok,
            fields: parts.map(|field| field.to_string()).collect(),
            rows: lines.map(|line| line.to_string()).collect(),
        })
    }

    /// Convert an error response into a [`PostlineError`], or return
    /// self when the response is successful.
    pub fn into_result(self) -> Result<Response> {
        if self.ok {
            Ok(self)
        } else {
            let category = self.fields.first().cloned().unwrap_or_default();
            let message = self.fields.get(1).cloned().unwrap_or_default();
            Err(PostlineError::protocol(format!("{category}: {message}")))
        }
    }

    /// First field parsed as u64, when present.
    pub fn field_u64(&self, index: usize) -> Option<u64> {
        self.fields.get(index).and_then(|text| text.parse().ok())
    }

    /// First field parsed as u32, when present.
    pub fn field_u32(&self, index: usize) -> Option<u32> {
        self.fields.get(index).and_then(|text| text.parse().ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_round_trips() {
        let commands = vec![
            Command::Ping,
            Command::CreateTopic {
                topic: "orders".into(),
                partitions: 4,
            },
            Command::Produce {
                topic: "orders".into(),
                partition: None,
                key: Some(b"order-42".to_vec()),
                value: vec![0, 1, 2, 250, 255],
                headers: vec![Header::new("source", "checkout"), Header::new("trace", "abc")],
            },
            Command::Produce {
                topic: "orders".into(),
                partition: Some(2),
                key: None,
                value: b"plain".to_vec(),
                headers: Vec::new(),
            },
            Command::Fetch {
                topic: "orders".into(),
                partition: 1,
                offset: 99,
                max_records: 10,
            },
            Command::Join {
                group: "billing".into(),
                member: "member-1".into(),
                topics: vec!["orders".into(), "payments".into()],
            },
            Command::Ack {
                group: "billing".into(),
                topic: "orders".into(),
                partition: 0,
                offset: 7,
            },
            Command::Compact {
                topic: "orders".into(),
                partition: 3,
            },
        ];
        for command in commands {
            let encoded = command.encode();
            let parsed = Command::parse(&encoded).unwrap();
            assert_eq!(parsed, command, "round trip failed for {encoded}");
        }
    }

    #[test]
    fn parse_rejects_garbage() {
        assert!(Command::parse("").is_err());
        assert!(Command::parse("WAT").is_err());
        assert!(Command::parse("FETCH\torders\tx\t0\t1").is_err());
        assert!(Command::parse("PRODUCE\torders\t-1\t-\tnot!base64\t-").is_err());
        assert!(Command::parse("JOIN\tg\tm\t").is_err());
    }

    #[test]
    fn record_row_round_trip() {
        let mut record = MessageRecord::with_key(b"order-9".to_vec(), vec![9, 8, 7, 0]);
        record.offset = 123;
        record.timestamp_ms = 1_700_000_000_000;
        record.set_header("kind", "created");
        let row = encode_record_row(&record);
        let parsed = parse_record_row(&row).unwrap();
        assert_eq!(parsed, record);
    }

    #[test]
    fn headers_round_trip_and_validation() {
        assert_eq!(encode_headers(&[]), "-");
        assert!(parse_headers("-").unwrap().is_empty());
        let headers = parse_headers("a=1;b=two").unwrap();
        assert_eq!(headers.len(), 2);
        assert!(parse_headers("bad name=1").is_err());
        assert!(parse_headers("noequals").is_err());
    }

    #[test]
    fn response_parsing() {
        let payload = ok_response("2", &["row-one".into(), "row-two".into()]);
        let response = Response::parse(&payload).unwrap();
        assert!(response.ok);
        assert_eq!(response.field_u64(0), Some(2));
        assert_eq!(response.rows.len(), 2);

        let payload = err_response(&PostlineError::TopicNotFound("orders".into()));
        let response = Response::parse(&payload).unwrap();
        assert!(!response.ok);
        assert_eq!(response.fields[0], "topic_not_found");
        assert!(response.into_result().is_err());
    }
}
