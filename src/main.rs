use session_sharing_protocol_server::{Config, Registry, app, shutdown_signal};
use tokio::net::TcpListener;
use tracing_subscriber::{EnvFilter, fmt, layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(fmt::layer())
        .init();

    let config = Config::from_args();
    let listener = TcpListener::bind(config.bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let registry = Registry::new(config.clone());
    registry.spawn_maintenance_task();

    tracing::info!("listening on {local_addr}");
    axum::serve(listener, app(registry))
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}
