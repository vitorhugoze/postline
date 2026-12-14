//! TCP server: accepts connections and serves protocol frames.
//!
//! One thread per connection, bounded by the configured maximum.
//! Each connection reads framed requests, hands the command line to
//! the broker, and writes back a framed response. A background
//! maintenance thread periodically evicts expired group members and
//! applies retention. Shutdown is cooperative through an atomic flag
//! so the process can sync logs before exiting.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::broker::Broker;
use crate::codec::{encode_frame, Frame, FrameDecoder};
use crate::config::LogLevel;
use crate::error::{PostlineError, Result};
use crate::protocol::{FRAME_KIND_REQUEST, FRAME_KIND_RESPONSE};
use crate::timeutil::{format_timestamp_ms, now_ms};

/// Handle to a running server, used to shut it down cleanly.
pub struct ServerHandle {
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
    maintenance_thread: Option<JoinHandle<()>>,
    local_addr: std::net::SocketAddr,
}

impl ServerHandle {
    /// Address the server is listening on.
    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.local_addr
    }

    /// Whether shutdown has been requested.
    pub fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    /// Request shutdown and wait for the accept and maintenance
    /// threads to finish. Connection threads are detached; they exit
    /// when their clients disconnect or the process ends.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.maintenance_thread.take() {
            let _ = handle.join();
        }
    }
}

/// Log one line to stderr when the configured level allows it.
pub fn log_line(configured: LogLevel, level: LogLevel, message: &str) {
    if configured.allows(level) {
        eprintln!(
            "{} {:<5} {}",
            format_timestamp_ms(now_ms()),
            level.as_str().to_uppercase(),
            message
        );
    }
}

/// Start serving the broker on the configured bind address.
///
/// Returns immediately with a handle; the accept loop runs on its
/// own thread. Binding to port 0 picks a free port, which tests use.
pub fn serve(broker: Broker) -> Result<ServerHandle> {
    let bind_addr = broker.config().bind_addr.clone();
    let listener = TcpListener::bind(&bind_addr).map_err(|err| {
        PostlineError::Network(std::io::Error::new(
            err.kind(),
            format!("cannot bind {bind_addr}: {err}"),
        ))
    })?;
    listener.set_nonblocking(true)?;
    let local_addr = listener.local_addr()?;
    let log_level = broker.config().log_level;
    log_line(
        log_level,
        LogLevel::Info,
        &format!("postline listening on {local_addr}"),
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    let active_connections = Arc::new(AtomicUsize::new(0));
    let max_connections = broker.config().max_connections;
    let request_timeout = Duration::from_millis(broker.config().request_timeout_ms.max(1));

    let accept_broker = broker.clone();
    let accept_shutdown = Arc::clone(&shutdown);
    let accept_thread = thread::spawn(move || {
        while !accept_shutdown.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, peer)) => {
                    let current = active_connections.fetch_add(1, Ordering::SeqCst) + 1;
                    if current > max_connections {
                        active_connections.fetch_sub(1, Ordering::SeqCst);
                        log_line(
                            log_level,
                            LogLevel::Warn,
                            &format!(
                                "rejecting connection from {peer}: connection limit {max_connections} reached"
                            ),
                        );
                        drop(stream);
                        continue;
                    }
                    accept_broker.metrics().connection_opened();
                    let connection_broker = accept_broker.clone();
                    let counter = Arc::clone(&active_connections);
                    thread::spawn(move || {
                        handle_connection(stream, connection_broker, request_timeout, log_level);
                        counter.fetch_sub(1, Ordering::SeqCst);
                    });
                }
                Err(ref err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(err) => {
                    log_line(
                        log_level,
                        LogLevel::Error,
                        &format!("accept failed: {err}"),
                    );
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
        log_line(log_level, LogLevel::Info, "accept loop stopped");
    });

    let maintenance_broker = broker;
    let maintenance_shutdown = Arc::clone(&shutdown);
    let retention_check_ms = maintenance_broker.config().retention_check_ms.max(250);
    let maintenance_thread = thread::spawn(move || {
        let mut elapsed_ms = 0u64;
        while !maintenance_shutdown.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(250));
            elapsed_ms += 250;
            let evicted = maintenance_broker.evict_expired_members();
            if evicted > 0 {
                log_line(
                    log_level,
                    LogLevel::Info,
                    &format!("evicted {evicted} expired group member(s)"),
                );
            }
            if elapsed_ms >= retention_check_ms {
                elapsed_ms = 0;
                match maintenance_broker.run_retention() {
                    Ok((deleted, reclaimed)) if deleted > 0 => {
                        log_line(
                            log_level,
                            LogLevel::Info,
                            &format!(
                                "retention deleted {deleted} segment(s), reclaimed {reclaimed} bytes"
                            ),
                        );
                    }
                    Ok(_) => {}
                    Err(err) => {
                        log_line(
                            log_level,
                            LogLevel::Warn,
                            &format!("retention pass failed: {err}"),
                        );
                    }
                }
            }
        }
    });

    Ok(ServerHandle {
        shutdown,
        accept_thread: Some(accept_thread),
        maintenance_thread: Some(maintenance_thread),
        local_addr,
    })
}

/// Serve one client connection until it closes or times out.
fn handle_connection(
    mut stream: TcpStream,
    broker: Broker,
    request_timeout: Duration,
    log_level: LogLevel,
) {
    let peer = stream
        .peer_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let _ = stream.set_read_timeout(Some(request_timeout));
    let _ = stream.set_write_timeout(Some(request_timeout));
    let _ = stream.set_nodelay(true);
    log_line(
        log_level,
        LogLevel::Debug,
        &format!("connection opened from {peer}"),
    );

    let mut decoder = FrameDecoder::new();
    let mut buffer = [0u8; 16 * 1024];
    'connection: loop {
        match stream.read(&mut buffer) {
            Ok(0) => break 'connection,
            Ok(count) => {
                decoder.push(&buffer[..count]);
                loop {
                    match decoder.next_frame() {
                        Ok(Some(frame)) => {
                            let response = process_frame(&broker, &frame);
                            match encode_frame(&response) {
                                Ok(bytes) => {
                                    if stream.write_all(&bytes).is_err() {
                                        break 'connection;
                                    }
                                    let _ = stream.flush();
                                }
                                Err(err) => {
                                    log_line(
                                        log_level,
                                        LogLevel::Error,
                                        &format!("cannot encode response for {peer}: {err}"),
                                    );
                                    break 'connection;
                                }
                            }
                        }
                        Ok(None) => break,
                        Err(err) => {
                            // A framing error means the byte stream is
                            // desynchronized; the only safe move is to
                            // close the connection.
                            log_line(
                                log_level,
                                LogLevel::Warn,
                                &format!("closing connection from {peer}: {err}"),
                            );
                            break 'connection;
                        }
                    }
                }
            }
            Err(ref err)
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.kind() == std::io::ErrorKind::TimedOut =>
            {
                log_line(
                    log_level,
                    LogLevel::Debug,
                    &format!("connection from {peer} timed out"),
                );
                break 'connection;
            }
            Err(err) => {
                log_line(
                    log_level,
                    LogLevel::Debug,
                    &format!("connection from {peer} ended: {err}"),
                );
                break 'connection;
            }
        }
    }
    broker.metrics().connection_closed();
    log_line(
        log_level,
        LogLevel::Debug,
        &format!("connection closed from {peer}"),
    );
}

/// Turn one request frame into a response frame.
fn process_frame(broker: &Broker, frame: &Frame) -> Frame {
    if frame.kind != FRAME_KIND_REQUEST {
        let error = PostlineError::protocol(format!(
            "expected request frame kind {FRAME_KIND_REQUEST}, got {}",
            frame.kind
        ));
        return Frame::text(
            FRAME_KIND_RESPONSE,
            &crate::protocol::err_response(&error),
        );
    }
    match frame.payload_text() {
        Ok(line) => Frame::text(FRAME_KIND_RESPONSE, &broker.handle_command(line)),
        Err(err) => {
            let error = PostlineError::protocol(format!("request is not valid text: {err}"));
            Frame::text(
                FRAME_KIND_RESPONSE,
                &crate::protocol::err_response(&error),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Client;
    use crate::config::BrokerConfig;

    fn test_broker(label: &str) -> (Broker, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "postline-server-{}-{label}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = BrokerConfig::default();
        config.data_dir = dir.clone();
        config.bind_addr = "127.0.0.1:0".to_string();
        config.log_level = LogLevel::Error;
        (Broker::open(config).unwrap(), dir)
    }

    #[test]
    fn serves_requests_over_tcp() {
        let (broker, dir) = test_broker("tcp");
        let handle = serve(broker).unwrap();
        let addr = handle.local_addr().to_string();
        let mut client = Client::connect(&addr).unwrap();
        assert!(client.ping().unwrap());
        client.create_topic("orders", 2).unwrap();
        let produced = client
            .produce("orders", None, Some(b"order-1"), b"created", &[])
            .unwrap();
        let records = client
            .fetch("orders", produced.partition, 0, 10)
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].value_text(), Some("created"));
        drop(client);
        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shutdown_is_clean() {
        let (broker, dir) = test_broker("shutdown");
        let handle = serve(broker).unwrap();
        assert!(!handle.is_shutting_down());
        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
