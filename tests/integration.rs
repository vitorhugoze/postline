//! End-to-end tests: real TCP server, real client library, real
//! files on disk, including a server restart in the middle.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use postline::broker::Broker;
use postline::client::{Client, Consumer, Producer};
use postline::config::{BrokerConfig, LogLevel};
use postline::record::Header;
use postline::server::{serve, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_data_dir(label: &str) -> PathBuf {
    let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "postline-integration-{}-{label}-{unique}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start(data_dir: &PathBuf) -> (String, ServerHandle) {
    let mut config = BrokerConfig::default();
    config.data_dir = data_dir.clone();
    config.bind_addr = "127.0.0.1:0".to_string();
    config.log_level = LogLevel::Error;
    config.segment_max_bytes = 16 * 1024;
    config.max_delivery_attempts = 2;
    config.redelivery_base_delay_ms = 5;
    let broker = Broker::open(config).expect("broker opens");
    let handle = serve(broker).expect("server starts");
    (handle.local_addr().to_string(), handle)
}

#[test]
fn produce_consume_ack_and_restart() {
    let dir = temp_data_dir("restart");
    let (addr, handle) = start(&dir);

    let mut admin = Client::connect(&addr).unwrap();
    admin.create_topic("orders", 3).unwrap();

    let mut producer = Producer::connect(&addr, "orders").unwrap();
    for i in 0..30 {
        producer
            .send_with_headers(
                Some(format!("order-{i}").as_bytes()),
                format!("created-{i}").as_bytes(),
                &[Header::new("source", "checkout")],
            )
            .unwrap();
    }

    let mut consumer = Consumer::connect(&addr, "billing", "member-1", &["orders"]).unwrap();
    let mut seen = Vec::new();
    for _ in 0..20 {
        let batch = consumer.poll(10).unwrap();
        if batch.is_empty() {
            break;
        }
        for item in &batch {
            seen.push(item.record.value_text().unwrap().to_string());
            consumer.ack(item).unwrap();
        }
    }
    assert_eq!(seen.len(), 30);
    consumer.close().unwrap();
    handle.shutdown();

    // Restart on the same data directory: topics, records and the
    // group's committed offsets must all survive.
    let (addr, handle) = start(&dir);
    let mut admin = Client::connect(&addr).unwrap();
    let topics = admin.list_topics().unwrap();
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].2, 30);

    let mut consumer = Consumer::connect(&addr, "billing", "member-1", &["orders"]).unwrap();
    let batch = consumer.poll(10).unwrap();
    assert!(
        batch.is_empty(),
        "committed offsets must survive restart, got {} records",
        batch.len()
    );
    consumer.close().unwrap();

    // A fresh group still sees everything from the beginning.
    let mut consumer = Consumer::connect(&addr, "reporting", "member-1", &["orders"]).unwrap();
    let mut count = 0;
    for _ in 0..20 {
        let batch = consumer.poll(10).unwrap();
        if batch.is_empty() {
            break;
        }
        count += batch.len();
        for item in &batch {
            consumer.ack(item).unwrap();
        }
    }
    assert_eq!(count, 30);
    consumer.close().unwrap();
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn two_members_split_partitions() {
    let dir = temp_data_dir("members");
    let (addr, handle) = start(&dir);
    let mut admin = Client::connect(&addr).unwrap();
    admin.create_topic("events", 4).unwrap();

    let mut first = Consumer::connect(&addr, "workers", "member-1", &["events"]).unwrap();
    assert_eq!(first.assignment().len(), 4);
    let mut second = Consumer::connect(&addr, "workers", "member-2", &["events"]).unwrap();
    first.refresh_assignment().unwrap();
    assert_eq!(first.assignment().len(), 2);
    assert_eq!(second.assignment().len(), 2);

    // Assignments are disjoint and cover every partition.
    let mut covered: Vec<u32> = first
        .assignment()
        .iter()
        .chain(second.assignment().iter())
        .map(|(_, partition)| *partition)
        .collect();
    covered.sort();
    assert_eq!(covered, vec![0, 1, 2, 3]);

    first.close().unwrap();
    second.refresh_assignment().unwrap();
    assert_eq!(second.assignment().len(), 4);
    second.close().unwrap();
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rejected_message_lands_in_dead_letter_topic() {
    let dir = temp_data_dir("dead-letter");
    let (addr, handle) = start(&dir);
    let mut admin = Client::connect(&addr).unwrap();
    admin.create_topic("orders", 1).unwrap();
    admin
        .produce("orders", Some(0), Some(b"order-1"), b"broken", &[])
        .unwrap();

    let mut consumer = Consumer::connect(&addr, "billing", "member-1", &["orders"]).unwrap();
    let mut outcome = String::new();
    for _ in 0..4 {
        let batch = consumer.poll(1).unwrap();
        assert_eq!(batch.len(), 1);
        outcome = consumer.nack(&batch[0]).unwrap();
        if outcome == "dead-letter" {
            break;
        }
    }
    assert_eq!(outcome, "dead-letter");
    consumer.close().unwrap();

    let dead = admin.fetch("orders.dead", 0, 0, 10).unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].value_text(), Some("broken"));
    assert_eq!(dead[0].header("original-topic"), Some("orders"));
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compaction_and_retention_commands() {
    let dir = temp_data_dir("maintenance");
    let (addr, handle) = start(&dir);
    let mut admin = Client::connect(&addr).unwrap();
    admin.create_topic("inventory", 1).unwrap();
    for (key, value) in [
        ("item-1", "10"),
        ("item-2", "5"),
        ("item-1", "9"),
        ("item-1", "8"),
    ] {
        admin
            .produce("inventory", Some(0), Some(key.as_bytes()), value.as_bytes(), &[])
            .unwrap();
    }
    let (before, after, dropped) = admin.compact("inventory", 0).unwrap();
    assert_eq!((before, after, dropped), (4, 2, 2));
    let records = admin.fetch("inventory", 0, 0, 10).unwrap();
    let values: Vec<&str> = records.iter().filter_map(|r| r.value_text()).collect();
    assert_eq!(values, vec!["5", "8"]);

    // Retention with default policy (7 days) deletes nothing fresh.
    let (deleted, _) = admin.retention_run().unwrap();
    assert_eq!(deleted, 0);

    let metrics = admin.metrics().unwrap();
    assert!(metrics.iter().any(|(key, _)| key == "messages_produced"));
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn binary_payloads_survive_the_wire() {
    let dir = temp_data_dir("binary");
    let (addr, handle) = start(&dir);
    let mut admin = Client::connect(&addr).unwrap();
    admin.create_topic("blobs", 1).unwrap();
    let payload: Vec<u8> = (0u8..=255).collect();
    admin
        .produce("blobs", Some(0), None, &payload, &[])
        .unwrap();
    let records = admin.fetch("blobs", 0, 0, 1).unwrap();
    assert_eq!(records[0].value, payload);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
