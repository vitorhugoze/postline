//! Command line interface: server, producer, consumer and admin
//! commands in one binary.
//!
//! ```text
//! postline serve [--config FILE] [--addr HOST:PORT] [--data-dir DIR]
//! postline create-topic TOPIC [--partitions N] [--addr HOST:PORT]
//! postline delete-topic TOPIC [--addr HOST:PORT]
//! postline list-topics [--addr HOST:PORT]
//! postline describe TOPIC [--addr HOST:PORT]
//! postline produce TOPIC [--key KEY] [--partition N] [--header name=value]... VALUE
//! postline consume TOPIC [--group G] [--member M] [--max N] [--from-beginning]
//! postline group-lag GROUP [--addr HOST:PORT]
//! postline metrics [--addr HOST:PORT]
//! postline retention-run [--addr HOST:PORT]
//! postline compact TOPIC PARTITION [--addr HOST:PORT]
//! postline version
//! postline help
//! ```

use std::io::{BufRead, Write};
use std::path::PathBuf;

use crate::broker::Broker;
use crate::client::{Client, Consumer};
use crate::config::BrokerConfig;
use crate::error::{PostlineError, Result};
use crate::record::Header;
use crate::server::{log_line, serve};
use crate::timeutil::format_timestamp_ms;
use crate::{DEFAULT_ADDR, VERSION};

/// Parsed command line: positional arguments plus `--flag value`
/// pairs and boolean `--flag` switches.
#[derive(Debug, Default)]
pub struct Args {
    /// Positional arguments in order.
    pub positional: Vec<String>,
    /// Flags with values, in order of appearance.
    pub flags: Vec<(String, String)>,
    /// Boolean switches present on the command line.
    pub switches: Vec<String>,
}

impl Args {
    /// Parse arguments after the subcommand name.
    ///
    /// Flags listed in `value_flags` consume the next argument (or an
    /// `=value` suffix); everything else starting with `--` is a
    /// boolean switch. `--` stops flag parsing.
    pub fn parse(raw: &[String], value_flags: &[&str]) -> Result<Args> {
        let mut args = Args::default();
        let mut index = 0;
        let mut only_positional = false;
        while index < raw.len() {
            let item = &raw[index];
            if only_positional || !item.starts_with("--") {
                args.positional.push(item.clone());
                index += 1;
                continue;
            }
            if item == "--" {
                only_positional = true;
                index += 1;
                continue;
            }
            let body = &item[2..];
            if let Some((name, value)) = body.split_once('=') {
                args.flags.push((name.to_string(), value.to_string()));
                index += 1;
                continue;
            }
            if value_flags.contains(&body) {
                let value = raw.get(index + 1).ok_or_else(|| {
                    PostlineError::invalid(format!("flag --{body} needs a value"))
                })?;
                args.flags.push((body.to_string(), value.clone()));
                index += 2;
            } else {
                args.switches.push(body.to_string());
                index += 1;
            }
        }
        Ok(args)
    }

    /// Last value given for a flag, if any.
    pub fn flag(&self, name: &str) -> Option<&str> {
        self.flags
            .iter()
            .rev()
            .find(|(flag, _)| flag == name)
            .map(|(_, value)| value.as_str())
    }

    /// All values given for a repeated flag.
    pub fn flag_all(&self, name: &str) -> Vec<&str> {
        self.flags
            .iter()
            .filter(|(flag, _)| flag == name)
            .map(|(_, value)| value.as_str())
            .collect()
    }

    /// Whether a boolean switch was present.
    pub fn has_switch(&self, name: &str) -> bool {
        self.switches.iter().any(|switch| switch == name)
    }

    /// Positional argument by index, with a friendly error.
    pub fn require_positional(&self, index: usize, what: &str) -> Result<&str> {
        self.positional
            .get(index)
            .map(|value| value.as_str())
            .ok_or_else(|| PostlineError::invalid(format!("missing {what}")))
    }

    /// Flag value parsed as a number, with a default.
    pub fn flag_number<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T> {
        match self.flag(name) {
            Some(text) => text.parse::<T>().map_err(|_| {
                PostlineError::invalid(format!("flag --{name} is not a valid number: {text}"))
            }),
            None => Ok(default),
        }
    }

    /// Server address from `--addr`, or the default.
    pub fn addr(&self) -> String {
        self.flag("addr").unwrap_or(DEFAULT_ADDR).to_string()
    }
}

/// Help text printed by `postline help`.
pub fn help_text() -> String {
    format!(
        "postline {VERSION} - an original messaging system\n\
         \n\
         Usage:\n\
         \x20 postline serve [--config FILE] [--addr HOST:PORT] [--data-dir DIR]\n\
         \x20 postline create-topic TOPIC [--partitions N] [--addr HOST:PORT]\n\
         \x20 postline delete-topic TOPIC [--addr HOST:PORT]\n\
         \x20 postline list-topics [--addr HOST:PORT]\n\
         \x20 postline describe TOPIC [--addr HOST:PORT]\n\
         \x20 postline produce TOPIC [--key KEY] [--partition N] [--header name=value] VALUE\n\
         \x20 postline produce TOPIC --stdin [--key KEY]\n\
         \x20 postline consume TOPIC [--group G] [--member M] [--max N] [--from-beginning]\n\
         \x20 postline group-lag GROUP [--addr HOST:PORT]\n\
         \x20 postline metrics [--addr HOST:PORT]\n\
         \x20 postline retention-run [--addr HOST:PORT]\n\
         \x20 postline compact TOPIC PARTITION [--addr HOST:PORT]\n\
         \x20 postline version\n\
         \x20 postline help\n\
         \n\
         Default server address: {DEFAULT_ADDR}\n"
    )
}

/// Entry point used by `main`: dispatch on the subcommand.
///
/// Returns the process exit code: 0 on success, 1 on a handled
/// error, 2 on a usage error.
pub fn run(raw_args: &[String]) -> i32 {
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    match dispatch(raw_args, &mut out) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("error: {error}");
            if matches!(error, PostlineError::InvalidRequest(_)) {
                2
            } else {
                1
            }
        }
    }
}

fn dispatch(raw_args: &[String], out: &mut dyn Write) -> Result<()> {
    let Some(command) = raw_args.first() else {
        write!(out, "{}", help_text())?;
        return Ok(());
    };
    let rest = &raw_args[1..];
    match command.as_str() {
        "help" | "--help" | "-h" => {
            write!(out, "{}", help_text())?;
            Ok(())
        }
        "version" | "--version" | "-V" => {
            writeln!(out, "postline {VERSION}")?;
            Ok(())
        }
        "serve" => cmd_serve(rest, out),
        "create-topic" => cmd_create_topic(rest, out),
        "delete-topic" => cmd_delete_topic(rest, out),
        "list-topics" => cmd_list_topics(rest, out),
        "describe" => cmd_describe(rest, out),
        "produce" => cmd_produce(rest, out),
        "consume" => cmd_consume(rest, out),
        "group-lag" => cmd_group_lag(rest, out),
        "metrics" => cmd_metrics(rest, out),
        "retention-run" => cmd_retention_run(rest, out),
        "compact" => cmd_compact(rest, out),
        other => Err(PostlineError::invalid(format!(
            "unknown command: {other} (try: postline help)"
        ))),
    }
}

fn cmd_serve(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["config", "addr", "data-dir"])?;
    let mut config = match args.flag("config") {
        Some(path) => BrokerConfig::load(&PathBuf::from(path))?,
        None => BrokerConfig::default(),
    };
    if let Some(addr) = args.flag("addr") {
        config.bind_addr = addr.to_string();
    }
    if let Some(dir) = args.flag("data-dir") {
        config.data_dir = PathBuf::from(dir);
    }
    config.validate()?;
    let log_level = config.log_level;
    for line in config.summary_lines() {
        log_line(log_level, crate::config::LogLevel::Info, &line);
    }
    let broker = Broker::open(config)?;
    let handle = serve(broker.clone())?;
    writeln!(out, "postline serving on {}", handle.local_addr())?;
    writeln!(out, "press Ctrl-C to stop")?;
    out.flush()?;

    // Block until interrupted. Without a signal-handling crate the
    // portable approach is to park the main thread; Ctrl-C ends the
    // process and the append-only logs recover on next start. The
    // maintenance thread keeps retention and eviction running.
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}

fn cmd_create_topic(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr", "partitions"])?;
    let topic = args.require_positional(0, "topic name")?;
    let partitions: u32 = args.flag_number("partitions", 0)?;
    let mut client = Client::connect(&args.addr())?;
    let created = client.create_topic(topic, partitions)?;
    writeln!(out, "created topic {topic} with {created} partition(s)")?;
    Ok(())
}

fn cmd_delete_topic(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr"])?;
    let topic = args.require_positional(0, "topic name")?;
    let mut client = Client::connect(&args.addr())?;
    client.delete_topic(topic)?;
    writeln!(out, "deleted topic {topic}")?;
    Ok(())
}

fn cmd_list_topics(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr"])?;
    let mut client = Client::connect(&args.addr())?;
    let topics = client.list_topics()?;
    if topics.is_empty() {
        writeln!(out, "no topics")?;
        return Ok(());
    }
    writeln!(out, "{:<32} {:>10} {:>10} {:>12}", "topic", "partitions", "records", "bytes")?;
    for (name, partitions, records, bytes) in topics {
        writeln!(out, "{name:<32} {partitions:>10} {records:>10} {bytes:>12}")?;
    }
    Ok(())
}

fn cmd_describe(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr"])?;
    let topic = args.require_positional(0, "topic name")?;
    let mut client = Client::connect(&args.addr())?;
    let response = client.describe_topic(topic)?;
    let partitions = response.field_u32(1).unwrap_or(0);
    let created_ms = response
        .fields
        .get(2)
        .and_then(|text| text.parse::<i64>().ok())
        .unwrap_or(0);
    writeln!(
        out,
        "topic {topic}: {partitions} partition(s), created {}",
        format_timestamp_ms(created_ms)
    )?;
    writeln!(
        out,
        "{:>9} {:>10} {:>10} {:>10} {:>12} {:>8}",
        "partition", "earliest", "next", "records", "bytes", "segments"
    )?;
    for row in &response.rows {
        let fields: Vec<&str> = row.split('\t').collect();
        if fields.len() == 6 {
            writeln!(
                out,
                "{:>9} {:>10} {:>10} {:>10} {:>12} {:>8}",
                fields[0], fields[1], fields[2], fields[3], fields[4], fields[5]
            )?;
        }
    }
    Ok(())
}

fn cmd_produce(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr", "key", "partition", "header"])?;
    let topic = args.require_positional(0, "topic name")?.to_string();
    let partition: Option<u32> = match args.flag("partition") {
        Some(text) => Some(text.parse().map_err(|_| {
            PostlineError::invalid(format!("--partition is not a valid number: {text}"))
        })?),
        None => None,
    };
    let key = args.flag("key").map(|text| text.as_bytes().to_vec());
    let mut headers = Vec::new();
    for pair in args.flag_all("header") {
        let (name, value) = pair.split_once('=').ok_or_else(|| {
            PostlineError::invalid(format!("--header expects name=value, got: {pair}"))
        })?;
        headers.push(Header::new(name, value));
    }
    let mut client = Client::connect(&args.addr())?;

    if args.has_switch("stdin") {
        let stdin = std::io::stdin();
        let mut produced = 0u64;
        for line in stdin.lock().lines() {
            let line = line?;
            if line.is_empty() {
                continue;
            }
            client.produce(&topic, partition, key.as_deref(), line.as_bytes(), &headers)?;
            produced += 1;
        }
        writeln!(out, "produced {produced} message(s) to {topic}")?;
        return Ok(());
    }

    let value = args.require_positional(1, "message value (or --stdin)")?;
    let result = client.produce(&topic, partition, key.as_deref(), value.as_bytes(), &headers)?;
    writeln!(
        out,
        "produced to {topic}[{}] at offset {}",
        result.partition, result.offset
    )?;
    Ok(())
}

fn cmd_consume(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr", "group", "member", "max", "partition"])?;
    let topic = args.require_positional(0, "topic name")?.to_string();
    let max_records: usize = args.flag_number("max", 100usize)?;
    let from_beginning = args.has_switch("from-beginning");

    if let Some(group) = args.flag("group") {
        let member = args.flag("member").unwrap_or("member-1");
        let mut consumer = Consumer::connect(&args.addr(), group, member, &[&topic])?;
        if from_beginning {
            // Rewind every assigned partition to its earliest offset
            // by committing 0; fetches resume at the earliest
            // retained record.
            for (assigned_topic, partition) in consumer.assignment().to_vec() {
                consumer.commit(&assigned_topic, partition, 0)?;
            }
        }
        let mut consumed = 0usize;
        while consumed < max_records {
            let batch = consumer.poll(max_records - consumed)?;
            if batch.is_empty() {
                break;
            }
            for item in &batch {
                print_record(out, &item.topic, item.partition, &item.record)?;
                consumer.ack(item)?;
                consumed += 1;
            }
        }
        consumer.close()?;
        writeln!(out, "consumed {consumed} message(s)")?;
        return Ok(());
    }

    // Without a group, read directly from each partition (or one
    // explicit partition) starting at the earliest retained offset.
    let mut client = Client::connect(&args.addr())?;
    let description = client.describe_topic(&topic)?;
    let partition_count = description.field_u32(1).unwrap_or(1);
    let partitions: Vec<u32> = match args.flag("partition") {
        Some(text) => vec![text.parse().map_err(|_| {
            PostlineError::invalid(format!("--partition is not a valid number: {text}"))
        })?],
        None => (0..partition_count).collect(),
    };
    let mut consumed = 0usize;
    for partition in partitions {
        if consumed >= max_records {
            break;
        }
        let mut offset = 0u64;
        loop {
            if consumed >= max_records {
                break;
            }
            let records = client.fetch(&topic, partition, offset, max_records - consumed)?;
            if records.is_empty() {
                break;
            }
            for record in &records {
                print_record(out, &topic, partition, record)?;
                offset = record.offset + 1;
                consumed += 1;
            }
        }
    }
    writeln!(out, "consumed {consumed} message(s)")?;
    Ok(())
}

fn print_record(
    out: &mut dyn Write,
    topic: &str,
    partition: u32,
    record: &crate::record::MessageRecord,
) -> Result<()> {
    let key_text = record.key_text().unwrap_or("-");
    let value_text = match record.value_text() {
        Some(text) => text.to_string(),
        None => format!("<{} binary bytes>", record.value.len()),
    };
    writeln!(
        out,
        "{topic}[{partition}]@{} {} key={} value={}",
        record.offset,
        format_timestamp_ms(record.timestamp_ms),
        key_text,
        value_text
    )?;
    for header in &record.headers {
        writeln!(out, "    header {}={}", header.name, header.value)?;
    }
    Ok(())
}

fn cmd_group_lag(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr"])?;
    let group = args.require_positional(0, "group id")?;
    let mut client = Client::connect(&args.addr())?;
    let response = client.group_lag(group)?;
    if response.rows.is_empty() {
        writeln!(out, "group {group} has no tracked partitions")?;
        return Ok(());
    }
    writeln!(
        out,
        "{:<32} {:>9} {:>10} {:>10} {:>10}",
        "topic", "partition", "committed", "next", "lag"
    )?;
    for row in &response.rows {
        let fields: Vec<&str> = row.split('\t').collect();
        if fields.len() == 5 {
            writeln!(
                out,
                "{:<32} {:>9} {:>10} {:>10} {:>10}",
                fields[0], fields[1], fields[2], fields[3], fields[4]
            )?;
        }
    }
    Ok(())
}

fn cmd_metrics(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr"])?;
    let mut client = Client::connect(&args.addr())?;
    for (key, value) in client.metrics()? {
        writeln!(out, "{key}={value}")?;
    }
    Ok(())
}

fn cmd_retention_run(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr"])?;
    let mut client = Client::connect(&args.addr())?;
    let (deleted, reclaimed) = client.retention_run()?;
    writeln!(
        out,
        "retention deleted {deleted} segment(s), reclaimed {reclaimed} byte(s)"
    )?;
    Ok(())
}

fn cmd_compact(raw: &[String], out: &mut dyn Write) -> Result<()> {
    let args = Args::parse(raw, &["addr"])?;
    let topic = args.require_positional(0, "topic name")?;
    let partition_text = args.require_positional(1, "partition index")?;
    let partition: u32 = partition_text.parse().map_err(|_| {
        PostlineError::invalid(format!("partition is not a valid number: {partition_text}"))
    })?;
    let mut client = Client::connect(&args.addr())?;
    let (before, after, dropped) = client.compact(topic, partition)?;
    writeln!(
        out,
        "compacted {topic}[{partition}]: {before} record(s) before, {after} kept, {dropped} dropped"
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| item.to_string()).collect()
    }

    #[test]
    fn args_parse_flags_and_switches() {
        let args = Args::parse(
            &strings(&["orders", "--partitions", "4", "--from-beginning", "--addr=127.0.0.1:9000"]),
            &["partitions", "addr"],
        )
        .unwrap();
        assert_eq!(args.positional, vec!["orders".to_string()]);
        assert_eq!(args.flag("partitions"), Some("4"));
        assert_eq!(args.flag("addr"), Some("127.0.0.1:9000"));
        assert!(args.has_switch("from-beginning"));
        assert_eq!(args.addr(), "127.0.0.1:9000");
    }

    #[test]
    fn args_repeated_flags() {
        let args = Args::parse(
            &strings(&["--header", "a=1", "--header", "b=2"]),
            &["header"],
        )
        .unwrap();
        assert_eq!(args.flag_all("header"), vec!["a=1", "b=2"]);
        assert_eq!(args.flag("header"), Some("b=2"));
    }

    #[test]
    fn args_missing_flag_value_errors() {
        let result = Args::parse(&strings(&["--addr"]), &["addr"]);
        assert!(result.is_err());
    }

    #[test]
    fn args_double_dash_stops_flags() {
        let args = Args::parse(&strings(&["--", "--not-a-flag"]), &[]).unwrap();
        assert_eq!(args.positional, vec!["--not-a-flag".to_string()]);
    }

    #[test]
    fn help_mentions_commands() {
        let help = help_text();
        for word in ["serve", "create-topic", "produce", "consume", "metrics"] {
            assert!(help.contains(word), "help missing {word}");
        }
    }

    #[test]
    fn run_version_and_unknown() {
        assert_eq!(run(&strings(&["version"])), 0);
        assert_eq!(run(&strings(&["help"])), 0);
        assert_eq!(run(&strings(&["frobnicate"])), 2);
    }
}
