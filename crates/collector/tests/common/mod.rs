//! Helpers for tests that start the real collector. No Kafka is needed.
#![allow(dead_code)] // each test file uses a part of this

use std::fs::File;
use std::net::{Ipv4Addr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const TRADE: &str = include_str!("../../../../fixtures/binance-trade.json");

/// The collector process. Killed on drop so a failed assertion leaves nothing running.
pub struct Collector {
    child: Child,
    metrics_port: u16,
    log: PathBuf,
}

impl Collector {
    /// `name` must be unique: it names the log file.
    pub fn start(name: &str, base_url: &str, env: &[(&str, &str)]) -> Self {
        let metrics_port =
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap().local_addr().unwrap().port();
        let log = temp_path(&format!("{name}.log"));
        let child = Command::new(env!("CARGO_BIN_EXE_crypto-collector"))
            .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .env("COLLECTOR__BINANCE_BASE_URL", base_url)
            .env("COLLECTOR__KAFKA_BROKERS", "127.0.0.1:9")
            .env("COLLECTOR__METRICS_PORT", metrics_port.to_string())
            .envs(env.iter().copied())
            .stdout(Stdio::from(File::create(&log).unwrap()))
            .stderr(Stdio::from(File::options().append(true).open(&log).unwrap()))
            .spawn()
            .expect("start crypto-collector");
        Self { child, metrics_port, log }
    }

    pub fn exit_status(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().expect("query crypto-collector")
    }

    /// Ask the collector to stop, as `docker stop` does, and wait until it has.
    #[cfg(unix)]
    pub fn terminate(&mut self) -> ExitStatus {
        let pid = self.child.id().to_string();
        assert!(Command::new("kill").args(["-TERM", &pid]).status().unwrap().success());
        self.child.wait().unwrap()
    }

    /// Wait until the collector has stopped by itself.
    pub async fn wait_for_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.exit_status() {
                return status;
            }
            assert!(Instant::now() < deadline, "the collector must exit");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// The answer of `/metrics`, headers included.
    pub async fn metrics(&self) -> Option<String> {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, self.metrics_port)).await.ok()?;
        let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut body = String::new();
        stream.read_to_string(&mut body).await.ok()?;
        Some(body)
    }

    pub async fn messages_processed(&self) -> Option<u64> {
        let body = self.metrics().await?;
        let line = body.lines().find(|line| line.starts_with("messages_processed_total "))?;
        line.split(' ').nth(1)?.parse().ok()
    }

    pub async fn wait_for_messages(&mut self, count: u64, limit: Duration) {
        let deadline = Instant::now() + limit;
        loop {
            let seen = self.messages_processed().await.unwrap_or(0);
            if seen >= count {
                return;
            }
            assert_eq!(self.exit_status(), None, "the collector must not exit");
            assert!(Instant::now() < deadline, "got {seen} of {count} messages in {limit:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn temp_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR")).join(name)
}
