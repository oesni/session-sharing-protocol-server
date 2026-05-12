pub mod broadcast;
pub mod config;
pub mod error;
pub mod ids;
pub mod registry;
pub mod routes;
pub mod session;
pub mod sharer_loop;
pub mod viewer_loop;

pub use config::Config;
pub use registry::Registry;
pub use routes::app;

pub async fn shutdown_signal() {
    if let Err(err) = tokio::signal::ctrl_c().await {
        tracing::warn!("failed to listen for shutdown signal: {err}");
    }
}
