mod api;
mod blobs;
mod schedule;
mod store;

pub use blobs::{HistoryArchivePlugin, HistoryBlobStoragePlugin};

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use serde_json::Value;
use svod_kernel::{
    AppState,
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    jobs::JobQueue,
    migrations::Migration,
    platform::{Platform, Port},
    plugin::{Permission, Plugin, PluginDep, PluginManifest},
    storage::Storage,
};
use svod_plugin_host::{Connection, HistoryAccess, Query, QueryHistory, Registry, Snapshot};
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
    Migration::baseline(
        "004_schedule",
        "query_history_intervals",
        include_str!("../migrations/schedule.sql"),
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
        const ACTIONS: &[Permission] = &[Permission::new("history.read", "Read query history")];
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
            .context("History requires PostgreSQL")?;
        let store = Arc::new(store::HistoryStore::new(pool));
        platform.provide::<store::HistoryStore>(store.clone());
        platform.provide_named::<dyn svod_kernel::diagnostics::Probe>("history", store.clone())?;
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
        const PRUNE: &str = "history.prune";
        let history = state.require::<store::HistoryStore>();
        queue.register(
            PRUNE,
            Arc::new(move |_| {
                let history = history.clone();
                Box::pin(async move {
                    if !svod_kernel::runtime::draining() {
                        history.prune().await?;
                    }
                    Ok(())
                })
            }),
        );
        if !svod_kernel::runtime::scheduling_enabled() {
            return;
        }
        let weak = Arc::downgrade(state);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            let mut next_prune = tokio::time::Instant::now();
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let Some(state) = weak.upgrade() else {
                    break;
                };
                if svod_kernel::runtime::draining() {
                    break;
                }
                if tokio::time::Instant::now() >= next_prune {
                    next_prune = tokio::time::Instant::now() + Duration::from_secs(60);
                    if let Err(err) = queue.enqueue(PRUNE, Vec::new()).await {
                        tracing::warn!(%err, "Queue did not accept history cleanup");
                    }
                }
                match store::has_due(&state).await {
                    Ok(false) => continue,
                    Err(err) => {
                        tracing::error!(%err, "History scheduling error");
                        continue;
                    }
                    Ok(true) => (),
                }
                drop(state);
                if let Err(err) = queue.enqueue(POLL, Vec::new()).await {
                    tracing::error!(%err, "Queue did not accept history polling");
                    continue;
                }
                // Another replica can claim our batch and won't signal this process.
                if tokio::time::timeout(Duration::from_secs(10), done.notified())
                    .await
                    .is_err()
                {
                    tracing::debug!("No local confirmation of history polling");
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
    async fn read_sample(
        &self,
        state: &AppState,
        user: &AuthUser,
        snapshot: &Snapshot,
        conn: &Connection,
        query: &Query,
        args: &Value,
        id: i64,
    ) -> ApiResult<Option<svod_plugin_host::HistorySample>> {
        svod_plugin_rbac::authorize(state, user, "history.read", &conn.id).await?;
        let access = conn
            .history_access(state, snapshot, query, Some(user))
            .await?;
        let Some(stream) =
            store::stream(&self.pool, conn.instance, query, access.scope(), args).await?
        else {
            return Ok(None);
        };
        let key = store::StreamKey {
            instance: conn.instance,
            stream: stream.id,
        };
        let record = if id == 0 {
            let range = api::Range {
                args: Value::Null,
                from_ms: None,
                until_ms: None,
                before: None,
                limit: Some(1),
            };
            let (mut samples, _) = self.samples(key, &range, 1).await?;
            samples.pop()
        } else {
            match self.sample(key, id).await {
                Ok(sample) => Some(sample),
                Err(AppError::NotFound) => None,
                Err(error) => return Err(error),
            }
        };
        if !access.is_current(state, snapshot).await? {
            return Err(AppError::Conflict("Connections or bindings changed".into()));
        }
        record.map(store::Sample::into_rows).transpose()
    }

    async fn observe(
        &self,
        access: &HistoryAccess,
        conn: &Connection,
        query: &Query,
        args: &Value,
        rows: &[Value],
    ) -> ApiResult<()> {
        self.observe_query(access, conn, query, args, rows).await
    }
}
