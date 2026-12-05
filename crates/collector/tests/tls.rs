//! Black-box checks of the `wss://` path. They start the real binary, because
//! the crypto provider is process-wide state that only `main` sets up.

mod common;

use common::{temp_path, Collector, TRADE};
use futures::{SinkExt, StreamExt};
use rcgen::{generate_simple_self_signed, CertifiedKey};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::Message;

/// A TLS WebSocket server with a fresh self-signed certificate for `localhost`.
/// Every connection gets one trade event. Returns its URL, the number of completed
/// WebSocket handshakes, and the certificate as PEM.
async fn tls_server() -> (String, Arc<AtomicUsize>, String) {
    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(signing_key.serialize_der()));
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("wss://localhost:{}", listener.local_addr().unwrap().port());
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
    (url, handshakes, cert.pem())
}

#[tokio::test]
async fn receives_an_event_over_wss() {
    let (url, handshakes, pem) = tls_server().await;
    let ca_file = temp_path("tls-test-ca.pem");
    std::fs::write(&ca_file, pem).unwrap();
    let env = [("COLLECTOR__TLS_CA_FILE", ca_file.to_str().unwrap())];
    let mut collector = Collector::start("tls-trusted", &url, &env);

    collector.wait_for_messages(1, Duration::from_secs(20)).await;
    assert!(handshakes.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn rejects_an_untrusted_certificate_without_exiting() {
    let (url, handshakes, _) = tls_server().await;
    let env = [("COLLECTOR__RECONNECT_BASE_DELAY_MS", "200")];
    let mut collector = Collector::start("tls-untrusted", &url, &env);

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        assert_eq!(collector.exit_status(), None, "the collector must keep retrying");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(handshakes.load(Ordering::SeqCst), 0, "the certificate must not be trusted");
    assert_eq!(collector.messages_processed().await, Some(0));
}
