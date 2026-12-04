use crypto_processor::{Processor, ProcessorConfig};
use crypto_shared::{router, shutdown_signal, Metrics};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut shutdown = std::pin::pin!(shutdown_signal()?);
    let config = ProcessorConfig::from_file("config/processor.toml")?;
    let metrics_port = config.metrics_port;
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::try_new(&config.log_level)?)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let metrics = Metrics::new()?;
    let processor = tokio::select! {
        processor = Processor::new(config, metrics.clone()) => processor?,
        _ = &mut shutdown => return Ok(()),
    };

    // Start the HTTP server for health and metrics
    let app = router(metrics);

    let addr = format!("0.0.0.0:{metrics_port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;

    tokio::select! {
        result = axum::serve(listener, app) => result?,
        result = processor.run(shutdown) => result?,
    }

    Ok(())
}
