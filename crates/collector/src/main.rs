use crypto_collector::{install_crypto_provider, Collector, CollectorConfig, ConnectionManager};
use crypto_shared::{router, shutdown_signal, Metrics};
use std::sync::Arc;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    install_crypto_provider();
    let shutdown = shutdown_signal()?;
    let config = CollectorConfig::from_file("config/collector.toml")?;
    let metrics_port = config.metrics_port;
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::try_new(&config.log_level)?)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let metrics = Metrics::new()?;
    let connection_manager = ConnectionManager::new(config.clone());
    let collector = Arc::new(Collector::new(config, connection_manager, metrics.clone())?);

    // Start the HTTP server for health and metrics
    let app = router(metrics);

    let addr = format!("0.0.0.0:{metrics_port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;

    tokio::select! {
        result = axum::serve(listener, app) => result?,
        result = collector.clone().run() => result?,
        _ = shutdown => {
            collector.stop().await;
            // Closing the Kafka client can take half a minute when Kafka does not answer,
            // and there is nothing left to send.
            std::process::exit(0);
        }
    }

    Ok(())
}
