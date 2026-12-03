//! Black-box checks of the `wss://` path. They start the real binary, because
//! the crypto provider is process-wide state that only `main` sets up.

use futures::{SinkExt, StreamExt};
use rcgen::{generate_simple_self_signed, CertifiedKey};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;
use std::net::{Ipv4Addr, TcpListener as StdTcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::Message;

const TRADE: &str = include_str!("../../../fixtures/binance-trade.json");

/// The collector process. Killed on drop so a failed assertion leaves nothing running.
struct CollectorProcess(Child);

impl CollectorProcess {
    fn start(ws_port: u16, metrics_port: u16, ca_file: Option<&Path>) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_crypto-collector"));
        command
            .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .env("COLLECTOR__BINANCE_BASE_URL", format!("wss://localhost:{ws_port}"))
            .env("COLLECTOR__KAFKA_BROKERS", "127.0.0.1:9")
            .env("COLLECTOR__METRICS_PORT", metrics_port.to_string())
            .env("COLLECTOR__RECONNECT_BASE_DELAY_MS", "200")
            .stdout(Stdio::null());
        if let Some(path) = ca_file {
            command.env("COLLECTOR__TLS_CA_FILE", path);
        }
        Self(command.spawn().expect("start crypto-collector"))
    }

    fn exit_status(&mut self) -> Option<std::process::ExitStatus> {
        self.0.try_wait().expect("query crypto-collector")
    }
}

impl Drop for CollectorProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap().local_addr().unwrap().port()
}

/// A TLS WebSocket server with a fresh self-signed certificate for `localhost`.
/// Every connection gets one trade event. Returns the port, the number of
/// completed WebSocket handshakes, and the certificate as PEM.
async fn tls_server() -> (u16, Arc<AtomicUsize>, String) {
    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(signing_key.serialize_der()));
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handshakes = Arc::new(AtomicUsize::new(0));

    let counter = handshakes.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (acceptor, counter) = (acceptor.clone(), counter.clone());
            tokio::spawn(async move {
                let Ok(stream) = acceptor.accept(stream).await else { return };
                let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else { return };
                counter.fetch_add(1, Ordering::SeqCst);
                let _ = socket.send(Message::Text(TRADE.trim().into())).await;
                while let Some(Ok(_)) = socket.next().await {}
            });
        }
    });
    (port, handshakes, cert.pem())
}

async fn messages_processed(metrics_port: u16) -> Option<u64> {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, metrics_port)).await.ok()?;
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut body = String::new();
    stream.read_to_string(&mut body).await.ok()?;
    let line = body.lines().find(|line| line.starts_with("messages_processed_total "))?;
    line.split(' ').nth(1)?.parse().ok()
}

fn write_ca(name: &str, pem: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    std::fs::write(&path, pem).unwrap();
    path
}

#[tokio::test]
async fn receives_an_event_over_wss() {
    let (port, handshakes, pem) = tls_server().await;
    let ca_file = write_ca("tls-test-ca.pem", &pem);
    let metrics_port = free_port();
    let mut collector = CollectorProcess::start(port, metrics_port, Some(&ca_file));

    let deadline = Instant::now() + Duration::from_secs(20);
    while messages_processed(metrics_port).await.unwrap_or(0) == 0 {
        assert_eq!(collector.exit_status(), None, "the collector must not exit");
        assert!(Instant::now() < deadline, "no event arrived over wss");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(handshakes.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn rejects_an_untrusted_certificate_without_exiting() {
    let (port, handshakes, _) = tls_server().await;
    let metrics_port = free_port();
    let mut collector = CollectorProcess::start(port, metrics_port, None);

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        assert_eq!(collector.exit_status(), None, "the collector must keep retrying");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(handshakes.load(Ordering::SeqCst), 0, "the certificate must not be trusted");
    assert_eq!(messages_processed(metrics_port).await, Some(0));
}
