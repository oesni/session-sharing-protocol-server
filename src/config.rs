use std::{net::SocketAddr, time::Duration};

use clap::Parser;

#[derive(Clone, Debug, Parser)]
#[command(author, version, about)]
pub struct Config {
    /// Address the WebSocket server listens on.
    #[arg(long, env = "SESSION_SHARING_BIND", default_value = "127.0.0.1:8080")]
    pub bind_addr: SocketAddr,

    /// Maximum live viewers in one session.
    #[arg(long, env = "SESSION_SHARING_MAX_VIEWERS", default_value_t = 64)]
    pub max_viewers_per_session: usize,

    /// Maximum counted payload bytes retained/relayed by one session.
    #[arg(long, env = "SESSION_SHARING_MAX_SESSION_BYTES", default_value_t = 64 * 1024 * 1024)]
    pub max_session_bytes: u64,

    /// Maximum raw WebSocket frame size accepted by axum.
    #[arg(long, env = "SESSION_SHARING_MAX_FRAME_BYTES", default_value_t = 16 * 1024 * 1024)]
    pub max_frame_bytes: usize,

    /// Maximum ordered terminal events retained for viewer catch-up.
    #[arg(
        long,
        env = "SESSION_SHARING_EVENT_LOG_CAPACITY",
        default_value_t = 20_000
    )]
    pub event_log_capacity: usize,

    /// Maximum aggregate bytes retained in the per-session event log.
    /// Oldest events are dropped first when either this or `event_log_capacity`
    /// is exceeded.
    #[arg(long, env = "SESSION_SHARING_EVENT_LOG_BYTES", default_value_t = 32 * 1024 * 1024)]
    pub event_log_max_bytes: u64,

    /// Outbound queue size per WebSocket connection.
    #[arg(long, env = "SESSION_SHARING_OUTBOUND_QUEUE", default_value_t = 256)]
    pub outbound_queue_size: usize,

    /// Seconds a disconnected sharer can resume before the session is ended.
    #[arg(
        long,
        env = "SESSION_SHARING_RECONNECT_GRACE_SECS",
        default_value_t = 60
    )]
    reconnect_grace_secs: u64,

    /// Seconds of connected sharer silence before the server ends the session.
    #[arg(long, env = "SESSION_SHARING_INACTIVITY_SECS", default_value_t = 60 * 30)]
    inactivity_secs: u64,

    /// Seconds an ended lingering session stays joinable for snapshot reads.
    #[arg(long, env = "SESSION_SHARING_LINGERING_TTL_SECS", default_value_t = 60 * 60 * 24 * 7)]
    lingering_ttl_secs: u64,

    /// Seconds between background maintenance passes.
    #[arg(
        long,
        env = "SESSION_SHARING_MAINTENANCE_INTERVAL_SECS",
        default_value_t = 5
    )]
    maintenance_interval_secs: u64,
}

impl Config {
    pub fn from_args() -> Self {
        Self::parse()
    }

    pub fn reconnect_grace(&self) -> Duration {
        Duration::from_secs(self.reconnect_grace_secs)
    }

    pub fn inactivity_timeout(&self) -> Duration {
        Duration::from_secs(self.inactivity_secs)
    }

    pub fn lingering_ttl(&self) -> Duration {
        Duration::from_secs(self.lingering_ttl_secs)
    }

    pub fn maintenance_interval(&self) -> Duration {
        Duration::from_secs(self.maintenance_interval_secs)
    }

    pub fn with_max_session_bytes(mut self, max_session_bytes: u64) -> Self {
        self.max_session_bytes = max_session_bytes;
        self
    }

    pub fn with_max_viewers_per_session(mut self, max_viewers_per_session: usize) -> Self {
        self.max_viewers_per_session = max_viewers_per_session;
        self
    }

    pub fn with_event_log_capacity(mut self, event_log_capacity: usize) -> Self {
        self.event_log_capacity = event_log_capacity;
        self
    }

    pub fn with_event_log_max_bytes(mut self, event_log_max_bytes: u64) -> Self {
        self.event_log_max_bytes = event_log_max_bytes;
        self
    }

    pub fn with_reconnect_grace_secs(mut self, secs: u64) -> Self {
        self.reconnect_grace_secs = secs;
        self
    }

    pub fn with_inactivity_secs(mut self, secs: u64) -> Self {
        self.inactivity_secs = secs;
        self
    }

    pub fn with_lingering_ttl_secs(mut self, secs: u64) -> Self {
        self.lingering_ttl_secs = secs;
        self
    }

    pub fn with_maintenance_interval_secs(mut self, secs: u64) -> Self {
        self.maintenance_interval_secs = secs;
        self
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:8080".parse().expect("valid default bind addr"),
            max_viewers_per_session: 64,
            max_session_bytes: 64 * 1024 * 1024,
            max_frame_bytes: 16 * 1024 * 1024,
            event_log_capacity: 20_000,
            event_log_max_bytes: 32 * 1024 * 1024,
            outbound_queue_size: 256,
            reconnect_grace_secs: 60,
            inactivity_secs: 60 * 30,
            lingering_ttl_secs: 60 * 60 * 24 * 7,
            maintenance_interval_secs: 5,
        }
    }
}
