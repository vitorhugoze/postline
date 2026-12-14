//! Client library: a synchronous connection plus producer and
//! consumer conveniences built on top of it.
//!
//! [`Client`] speaks the framed protocol from [`crate::protocol`]
//! over one TCP connection. Requests are strictly request/response,
//! so one client is used from one thread at a time; open more
//! connections for more parallelism. [`Producer`] binds a client to
//! a topic, and [`Consumer`] manages group membership, assignment,
//! polling and acknowledgement.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use crate::broker::ProduceResult;
use crate::codec::{encode_frame, Frame, FrameDecoder};
use crate::error::{PostlineError, Result};
use crate::protocol::{
    parse_record_row, Command, Response, FRAME_KIND_REQUEST, FRAME_KIND_RESPONSE,
};
use crate::record::{Header, MessageRecord};

/// One synchronous connection to a postline server.
pub struct Client {
    stream: TcpStream,
    decoder: FrameDecoder,
    addr: String,
}

impl Client {
    /// Connect to a server at `host:port`.
    pub fn connect(addr: &str) -> Result<Self> {
        Self::connect_with_timeout(addr, Duration::from_secs(10))
    }

    /// Connect with an explicit timeout for reads and writes.
    pub fn connect_with_timeout(addr: &str, timeout: Duration) -> Result<Self> {
        let socket_addr: std::net::SocketAddr = addr.parse().map_err(|_| {
            PostlineError::invalid(format!("address must be host:port with a numeric IP: {addr}"))
        })?;
        let stream = TcpStream::connect_timeout(&socket_addr, timeout)
            .map_err(PostlineError::Network)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        stream.set_nodelay(true)?;
        Ok(Client {
            stream,
            decoder: FrameDecoder::new(),
            addr: addr.to_string(),
        })
    }

    /// Address this client is connected to.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Send one command and wait for its response.
    pub fn request(&mut self, command: &Command) -> Result<Response> {
        let frame = Frame::text(FRAME_KIND_REQUEST, &command.encode());
        let bytes = encode_frame(&frame)?;
        self.stream
            .write_all(&bytes)
            .map_err(PostlineError::Network)?;
        self.stream.flush().map_err(PostlineError::Network)?;
        let response_frame = self.read_frame()?;
        if response_frame.kind != FRAME_KIND_RESPONSE {
            return Err(PostlineError::protocol(format!(
                "expected response frame kind {FRAME_KIND_RESPONSE}, got {}",
                response_frame.kind
            )));
        }
        let payload = response_frame.payload_text()?.to_string();
        Response::parse(&payload)?.into_result()
    }

    fn read_frame(&mut self) -> Result<Frame> {
        let mut buffer = [0u8; 16 * 1024];
        loop {
            if let Some(frame) = self.decoder.next_frame()? {
                return Ok(frame);
            }
            let count = self
                .stream
                .read(&mut buffer)
                .map_err(PostlineError::Network)?;
            if count == 0 {
                return Err(PostlineError::Network(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "server closed the connection",
                )));
            }
            self.decoder.push(&buffer[..count]);
        }
    }

    /// Liveness check.
    pub fn ping(&mut self) -> Result<bool> {
        let response = self.request(&Command::Ping)?;
        Ok(response.fields.first().map(|f| f == "pong").unwrap_or(false))
    }

    /// Create a topic; returns the partition count in effect.
    pub fn create_topic(&mut self, topic: &str, partitions: u32) -> Result<u32> {
        let response = self.request(&Command::CreateTopic {
            topic: topic.to_string(),
            partitions,
        })?;
        Ok(response.field_u32(2).unwrap_or(partitions))
    }

    /// Delete a topic and its data.
    pub fn delete_topic(&mut self, topic: &str) -> Result<()> {
        self.request(&Command::DeleteTopic {
            topic: topic.to_string(),
        })?;
        Ok(())
    }

    /// List topics as `(name, partitions, records, bytes)` rows.
    pub fn list_topics(&mut self) -> Result<Vec<(String, u32, u64, u64)>> {
        let response = self.request(&Command::ListTopics)?;
        let mut topics = Vec::new();
        for row in &response.rows {
            let fields: Vec<&str> = row.split('\t').collect();
            if fields.len() != 4 {
                return Err(PostlineError::protocol(format!(
                    "malformed topic row: {row}"
                )));
            }
            topics.push((
                fields[0].to_string(),
                parse_field(fields[1])?,
                parse_field(fields[2])?,
                parse_field(fields[3])?,
            ));
        }
        Ok(topics)
    }

    /// Describe a topic: returns the raw response for display code.
    pub fn describe_topic(&mut self, topic: &str) -> Result<Response> {
        self.request(&Command::Describe {
            topic: topic.to_string(),
        })
    }

    /// Publish one message.
    pub fn produce(
        &mut self,
        topic: &str,
        partition: Option<u32>,
        key: Option<&[u8]>,
        value: &[u8],
        headers: &[Header],
    ) -> Result<ProduceResult> {
        let response = self.request(&Command::Produce {
            topic: topic.to_string(),
            partition,
            key: key.map(|bytes| bytes.to_vec()),
            value: value.to_vec(),
            headers: headers.to_vec(),
        })?;
        let partition = response
            .field_u32(0)
            .ok_or_else(|| PostlineError::protocol("produce response missing partition"))?;
        let offset = response
            .field_u64(1)
            .ok_or_else(|| PostlineError::protocol("produce response missing offset"))?;
        Ok(ProduceResult { partition, offset })
    }

    /// Fetch records from an explicit offset.
    pub fn fetch(
        &mut self,
        topic: &str,
        partition: u32,
        offset: u64,
        max_records: usize,
    ) -> Result<Vec<MessageRecord>> {
        let response = self.request(&Command::Fetch {
            topic: topic.to_string(),
            partition,
            offset,
            max_records,
        })?;
        parse_record_rows(&response)
    }

    /// Fetch records for a group member from the committed offset.
    pub fn fetch_group(
        &mut self,
        group: &str,
        member: &str,
        topic: &str,
        partition: u32,
        max_records: usize,
    ) -> Result<Vec<MessageRecord>> {
        let response = self.request(&Command::FetchGroup {
            group: group.to_string(),
            member: member.to_string(),
            topic: topic.to_string(),
            partition,
            max_records,
        })?;
        parse_record_rows(&response)
    }

    /// Commit a group's next-to-consume offset.
    pub fn commit(&mut self, group: &str, topic: &str, partition: u32, offset: u64) -> Result<()> {
        self.request(&Command::Commit {
            group: group.to_string(),
            topic: topic.to_string(),
            partition,
            offset,
        })?;
        Ok(())
    }

    /// A group's committed offset, when it has one.
    pub fn committed(&mut self, group: &str, topic: &str, partition: u32) -> Result<Option<u64>> {
        let response = self.request(&Command::Committed {
            group: group.to_string(),
            topic: topic.to_string(),
            partition,
        })?;
        match response.fields.first().map(|text| text.as_str()) {
            Some("-1") | None => Ok(None),
            Some(text) => Ok(Some(parse_field(text)?)),
        }
    }

    /// Join a consumer group; returns the member's assignment.
    pub fn join_group(
        &mut self,
        group: &str,
        member: &str,
        topics: &[&str],
    ) -> Result<Vec<(String, u32)>> {
        let response = self.request(&Command::Join {
            group: group.to_string(),
            member: member.to_string(),
            topics: topics.iter().map(|topic| topic.to_string()).collect(),
        })?;
        let mut assignment = Vec::new();
        for row in &response.rows {
            let (topic, partition) = row
                .split_once('\t')
                .ok_or_else(|| PostlineError::protocol(format!("malformed assignment row: {row}")))?;
            assignment.push((topic.to_string(), parse_field(partition)?));
        }
        Ok(assignment)
    }

    /// Refresh a group membership heartbeat.
    pub fn heartbeat(&mut self, group: &str, member: &str) -> Result<()> {
        self.request(&Command::Heartbeat {
            group: group.to_string(),
            member: member.to_string(),
        })?;
        Ok(())
    }

    /// Leave a consumer group.
    pub fn leave_group(&mut self, group: &str, member: &str) -> Result<()> {
        self.request(&Command::Leave {
            group: group.to_string(),
            member: member.to_string(),
        })?;
        Ok(())
    }

    /// Acknowledge one processed record.
    pub fn ack(&mut self, group: &str, topic: &str, partition: u32, offset: u64) -> Result<()> {
        self.request(&Command::Ack {
            group: group.to_string(),
            topic: topic.to_string(),
            partition,
            offset,
        })?;
        Ok(())
    }

    /// Reject one record; returns the outcome word from the broker
    /// (`redeliver`, `dead-letter`, or `unknown`).
    pub fn nack(
        &mut self,
        group: &str,
        topic: &str,
        partition: u32,
        offset: u64,
    ) -> Result<String> {
        let response = self.request(&Command::Nack {
            group: group.to_string(),
            topic: topic.to_string(),
            partition,
            offset,
        })?;
        Ok(response.fields.first().cloned().unwrap_or_default())
    }

    /// Lag rows for a group as raw response lines.
    pub fn group_lag(&mut self, group: &str) -> Result<Response> {
        self.request(&Command::Lag {
            group: group.to_string(),
        })
    }

    /// Broker metrics as key=value rows.
    pub fn metrics(&mut self) -> Result<Vec<(String, String)>> {
        let response = self.request(&Command::Metrics)?;
        let mut pairs = Vec::new();
        for row in &response.rows {
            if let Some((key, value)) = row.split_once('=') {
                pairs.push((key.to_string(), value.to_string()));
            }
        }
        Ok(pairs)
    }

    /// Run one retention pass; returns `(segments_deleted, bytes_reclaimed)`.
    pub fn retention_run(&mut self) -> Result<(u64, u64)> {
        let response = self.request(&Command::RetentionRun)?;
        Ok((
            response.field_u64(0).unwrap_or(0),
            response.field_u64(1).unwrap_or(0),
        ))
    }

    /// Compact one partition; returns
    /// `(records_before, records_after, records_dropped)`.
    pub fn compact(&mut self, topic: &str, partition: u32) -> Result<(u64, u64, u64)> {
        let response = self.request(&Command::Compact {
            topic: topic.to_string(),
            partition,
        })?;
        Ok((
            response.field_u64(0).unwrap_or(0),
            response.field_u64(1).unwrap_or(0),
            response.field_u64(2).unwrap_or(0),
        ))
    }
}

fn parse_field<T: std::str::FromStr>(text: &str) -> Result<T> {
    text.parse::<T>()
        .map_err(|_| PostlineError::protocol(format!("bad numeric field: {text}")))
}

fn parse_record_rows(response: &Response) -> Result<Vec<MessageRecord>> {
    response.rows.iter().map(|row| parse_record_row(row)).collect()
}

/// A producer bound to one topic.
pub struct Producer {
    client: Client,
    topic: String,
}

impl Producer {
    /// Connect and bind to `topic`. The topic is not created
    /// automatically; create it first with [`Client::create_topic`].
    pub fn connect(addr: &str, topic: &str) -> Result<Self> {
        Ok(Producer {
            client: Client::connect(addr)?,
            topic: topic.to_string(),
        })
    }

    /// Wrap an existing client.
    pub fn from_client(client: Client, topic: &str) -> Self {
        Producer {
            client,
            topic: topic.to_string(),
        }
    }

    /// Topic this producer publishes to.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Publish a keyless message (round-robin partition).
    pub fn send(&mut self, value: &[u8]) -> Result<ProduceResult> {
        self.client.produce(&self.topic, None, None, value, &[])
    }

    /// Publish a keyed message (hash-routed partition).
    pub fn send_keyed(&mut self, key: &[u8], value: &[u8]) -> Result<ProduceResult> {
        self.client.produce(&self.topic, None, Some(key), value, &[])
    }

    /// Publish with headers.
    pub fn send_with_headers(
        &mut self,
        key: Option<&[u8]>,
        value: &[u8],
        headers: &[Header],
    ) -> Result<ProduceResult> {
        self.client.produce(&self.topic, None, key, value, headers)
    }

    /// Publish to an explicit partition.
    pub fn send_to_partition(
        &mut self,
        partition: u32,
        key: Option<&[u8]>,
        value: &[u8],
    ) -> Result<ProduceResult> {
        self.client
            .produce(&self.topic, Some(partition), key, value, &[])
    }

    /// Access the underlying client for admin operations.
    pub fn client_mut(&mut self) -> &mut Client {
        &mut self.client
    }
}

/// One record delivered to a [`Consumer`], with its coordinates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumedRecord {
    /// Topic the record came from.
    pub topic: String,
    /// Partition the record came from.
    pub partition: u32,
    /// The record itself.
    pub record: MessageRecord,
}

/// A consumer-group member with assignment-aware polling.
///
/// Delivery is at-least-once: records returned by [`Consumer::poll`]
/// stay pending until [`Consumer::ack`] commits past them. Rejecting
/// with [`Consumer::nack`] schedules redelivery with backoff and,
/// after the configured attempts, dead-lettering.
pub struct Consumer {
    client: Client,
    group: String,
    member: String,
    topics: Vec<String>,
    assignment: Vec<(String, u32)>,
    poll_cursor: usize,
}

impl Consumer {
    /// Connect, join the group, and fetch the initial assignment.
    pub fn connect(
        addr: &str,
        group: &str,
        member: &str,
        topics: &[&str],
    ) -> Result<Self> {
        let mut client = Client::connect(addr)?;
        let assignment = client.join_group(group, member, topics)?;
        Ok(Consumer {
            client,
            group: group.to_string(),
            member: member.to_string(),
            topics: topics.iter().map(|topic| topic.to_string()).collect(),
            assignment,
            poll_cursor: 0,
        })
    }

    /// Group id.
    pub fn group(&self) -> &str {
        &self.group
    }

    /// Member id.
    pub fn member(&self) -> &str {
        &self.member
    }

    /// Current partition assignment.
    pub fn assignment(&self) -> &[(String, u32)] {
        &self.assignment
    }

    /// Re-join to refresh the assignment after membership changes.
    pub fn refresh_assignment(&mut self) -> Result<()> {
        let topics: Vec<&str> = self.topics.iter().map(|topic| topic.as_str()).collect();
        self.assignment = self.client.join_group(&self.group, &self.member, &topics)?;
        self.poll_cursor = 0;
        Ok(())
    }

    /// Poll assigned partitions round-robin for up to `max_records`
    /// records in total. Returns an empty vector when caught up.
    pub fn poll(&mut self, max_records: usize) -> Result<Vec<ConsumedRecord>> {
        if self.assignment.is_empty() || max_records == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let partitions = self.assignment.len();
        for step in 0..partitions {
            if out.len() >= max_records {
                break;
            }
            let index = (self.poll_cursor + step) % partitions;
            let (topic, partition) = self.assignment[index].clone();
            let remaining = max_records - out.len();
            let records = self.client.fetch_group(
                &self.group,
                &self.member,
                &topic,
                partition,
                remaining,
            )?;
            for record in records {
                out.push(ConsumedRecord {
                    topic: topic.clone(),
                    partition,
                    record,
                });
            }
        }
        self.poll_cursor = (self.poll_cursor + 1) % partitions.max(1);
        Ok(out)
    }

    /// Acknowledge one consumed record.
    pub fn ack(&mut self, consumed: &ConsumedRecord) -> Result<()> {
        self.client.ack(
            &self.group,
            &consumed.topic,
            consumed.partition,
            consumed.record.offset,
        )
    }

    /// Reject one consumed record; returns the broker outcome word.
    pub fn nack(&mut self, consumed: &ConsumedRecord) -> Result<String> {
        self.client.nack(
            &self.group,
            &consumed.topic,
            consumed.partition,
            consumed.record.offset,
        )
    }

    /// Commit an explicit next offset for one partition.
    pub fn commit(&mut self, topic: &str, partition: u32, offset: u64) -> Result<()> {
        self.client.commit(&self.group, topic, partition, offset)
    }

    /// Committed offsets for every assigned partition.
    pub fn committed_offsets(&mut self) -> Result<BTreeMap<(String, u32), Option<u64>>> {
        let mut offsets = BTreeMap::new();
        for (topic, partition) in self.assignment.clone() {
            let offset = self.client.committed(&self.group, &topic, partition)?;
            offsets.insert((topic, partition), offset);
        }
        Ok(offsets)
    }

    /// Send a heartbeat to keep the membership alive.
    pub fn heartbeat(&mut self) -> Result<()> {
        self.client.heartbeat(&self.group, &self.member)
    }

    /// Leave the group gracefully.
    pub fn close(mut self) -> Result<()> {
        self.client.leave_group(&self.group, &self.member)
    }

    /// Access the underlying client for admin operations.
    pub fn client_mut(&mut self) -> &mut Client {
        &mut self.client
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::Broker;
    use crate::config::{BrokerConfig, LogLevel};
    use crate::server::serve;

    fn start_server(label: &str) -> (String, crate::server::ServerHandle, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "postline-client-{}-{label}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = BrokerConfig::default();
        config.data_dir = dir.clone();
        config.bind_addr = "127.0.0.1:0".to_string();
        config.log_level = LogLevel::Error;
        let broker = Broker::open(config).unwrap();
        let handle = serve(broker).unwrap();
        (handle.local_addr().to_string(), handle, dir)
    }

    #[test]
    fn producer_consumer_flow() {
        let (addr, handle, dir) = start_server("flow");
        let mut admin = Client::connect(&addr).unwrap();
        admin.create_topic("orders", 2).unwrap();

        let mut producer = Producer::connect(&addr, "orders").unwrap();
        for i in 0..6 {
            producer
                .send_keyed(format!("order-{i}").as_bytes(), format!("created-{i}").as_bytes())
                .unwrap();
        }

        let mut consumer =
            Consumer::connect(&addr, "billing", "member-1", &["orders"]).unwrap();
        assert_eq!(consumer.assignment().len(), 2);
        let mut seen = Vec::new();
        for _ in 0..10 {
            let batch = consumer.poll(10).unwrap();
            if batch.is_empty() {
                break;
            }
            for consumed in &batch {
                seen.push(consumed.record.value_text().unwrap().to_string());
                consumer.ack(consumed).unwrap();
            }
        }
        seen.sort();
        assert_eq!(seen.len(), 6);
        assert_eq!(seen[0], "created-0");
        consumer.close().unwrap();
        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn admin_operations() {
        let (addr, handle, dir) = start_server("admin");
        let mut client = Client::connect(&addr).unwrap();
        assert!(client.ping().unwrap());
        client.create_topic("orders", 3).unwrap();
        client.create_topic("payments", 1).unwrap();
        let topics = client.list_topics().unwrap();
        assert_eq!(topics.len(), 2);
        assert_eq!(topics[0].0, "orders");
        assert_eq!(topics[0].1, 3);
        let metrics = client.metrics().unwrap();
        assert!(metrics.iter().any(|(key, _)| key == "topics"));
        client.delete_topic("payments").unwrap();
        assert_eq!(client.list_topics().unwrap().len(), 1);
        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
