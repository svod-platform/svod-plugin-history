mod api;
mod blobs;
mod store;

pub use blobs::{HistoryArchivePlugin, HistoryBlobStoragePlugin};

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use serde_json::Value;
use svod_kernel::{
    AppState,
    error::ApiResult,
    jobs::JobQueue,
    migrations::Migration,
    platform::{Platform, Port},
    plugin::{Permission, Plugin, PluginDep, PluginManifest},
    storage::Storage,
};
use svod_plugin_host::{Connection, Query, QueryHistory, Registry, Snapshot};
use utoipa::OpenApi;

pub struct HistoryPlugin {
    _private: (),
}

impl HistoryPlugin {
    pub const fn core() -> Self {
        Self { _private: () }
    }
}

const MIGRATIONS: &[Migration] = &[
    Migration::new("001_streams", include_str!("../migrations/initial.sql")),
    Migration::new(
        "002_blob_payloads",
        include_str!("../migrations/blob_payloads.sql"),
    ),
    Migration::new(
        "003_access_scopes",
        include_str!("../migrations/access_scopes.sql"),
    ),
];

#[async_trait::async_trait]
impl Plugin for HistoryPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "history",
            name: "Query History",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: &[
                PluginDep {
                    id: "plugin-host",
                    version: "0.1",
                },
                PluginDep {
                    id: "rbac",
                    version: "0.1",
                },
            ],
            requires: &[Registry::NAME, Storage::NAME, <dyn JobQueue>::NAME],
            provides: &[<dyn QueryHistory>::NAME, store::HistoryStore::NAME],
            features: &["history"],
            default_enabled: true,
        }
    }

    fn permissions(&self) -> &'static [Permission] {
        const ACTIONS: &[Permission] =
            &[Permission::new("history.read", "Читать историю запросов")];
        ACTIONS
    }

    fn migrations(&self) -> &'static [Migration] {
        MIGRATIONS
    }

    async fn provide_ports(&self, platform: &mut Platform) -> anyhow::Result<()> {
        let pool = platform
            .require::<Storage>()
            .pool()
            .cloned()
            .context("Для истории нужен PostgreSQL")?;
        let store = Arc::new(store::HistoryStore::new(pool));
        platform.provide::<store::HistoryStore>(store.clone());
        platform.provide::<dyn QueryHistory>(store);
        Ok(())
    }

    fn wire(&self, state: &AppState) {
        const POLL: &str = "history.poll";
        let queue = state.require::<dyn JobQueue>();
        let worker = Arc::downgrade(state);
        let done = Arc::new(tokio::sync::Notify::new());
        let signal = done.clone();
        queue.register(
            POLL,
            Arc::new(move |_| {
                let state = worker.upgrade();
                let signal = signal.clone();
                Box::pin(async move {
                    let Some(state) = state else {
                        return Ok(());
                    };
                    let result = store::poll_due(&state).await;
                    signal.notify_one();
                    Ok(result?)
                })
            }),
        );
        let weak = Arc::downgrade(state);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let Some(state) = weak.upgrade() else {
                    break;
                };
                match store::has_due(&state).await {
                    Ok(false) => continue,
                    Err(err) => {
                        tracing::error!(%err, "Ошибка расписания истории");
                        continue;
                    }
                    Ok(true) => (),
                }
                drop(state);
                if let Err(err) = queue.enqueue(POLL, Vec::new()).await {
                    tracing::error!(%err, "Очередь не приняла опрос истории");
                    continue;
                }
                // Another replica can claim our batch and won't signal this process.
                if tokio::time::timeout(Duration::from_secs(10), done.notified())
                    .await
                    .is_err()
                {
                    tracing::debug!("Нет локального подтверждения опроса истории");
                }
            }
        });
    }

    fn routes(&self) -> axum::Router<AppState> {
        api::routes()
    }
    fn openapi(&self) -> Option<utoipa::openapi::OpenApi> {
        Some(api::Doc::openapi())
    }
}

#[async_trait::async_trait]
impl QueryHistory for store::HistoryStore {
    async fn observe(
        &self,
        snapshot: &Snapshot,
        conn: &Connection,
        query: &Query,
        args: &Value,
        rows: &[Value],
    ) -> ApiResult<()> {
        self.observe_query(snapshot, conn, query, args, rows).await
    }
}
