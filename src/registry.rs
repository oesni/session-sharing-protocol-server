use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::Instant,
};

use dashmap::DashMap;
use session_sharing_protocol::common::SessionId;
use tokio::time;

use crate::{Config, session::Session};

pub type SessionHandle = Arc<Mutex<Session>>;

#[derive(Clone)]
pub struct Registry {
    sessions: Arc<DashMap<SessionId, SessionHandle>>,
    config: Config,
}

impl Registry {
    pub fn new(config: Config) -> Self {
        Self {
            sessions: Arc::new(DashMap::new()),
            config,
        }
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn insert(&self, session: Session) -> SessionHandle {
        let id = session.id;
        let handle = Arc::new(Mutex::new(session));
        self.sessions.insert(id, handle.clone());
        handle
    }

    pub fn get(&self, id: &SessionId) -> Option<SessionHandle> {
        self.sessions.get(id).map(|entry| entry.value().clone())
    }

    pub fn remove(&self, id: &SessionId) {
        self.sessions.remove(id);
    }

    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    pub fn spawn_maintenance_task(&self) {
        let registry = self.clone();
        tokio::spawn(async move {
            let mut interval = time::interval(registry.config.maintenance_interval());
            loop {
                interval.tick().await;
                registry.maintenance_tick();
            }
        });
    }

    pub fn maintenance_tick(&self) {
        let now = Instant::now();
        let mut remove = Vec::new();

        for entry in self.sessions.iter() {
            let id = *entry.key();
            let handle = entry.value().clone();
            let mut session = lock_session(&handle);
            if session.apply_maintenance(now, &self.config) {
                remove.push(id);
            }
        }

        for id in remove {
            self.remove(&id);
        }
    }
}

pub fn lock_session(handle: &SessionHandle) -> MutexGuard<'_, Session> {
    handle
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
