use anyhow::Context;
use svod_kernel::{
    blobs::BlobStore,
    error::{ApiResult, AppError},
    platform::{Platform, Port},
    plugin::{Plugin, PluginDep, PluginManifest},
    storage::internal,
};
use utoipa::OpenApi;
use uuid::Uuid;

use crate::{
    api,
    store::{HistoryStore, Sample, StreamKey},
};

pub struct HistoryBlobStoragePlugin;
pub struct HistoryArchivePlugin;

const DEPS: &[PluginDep] = &[PluginDep {
    id: "history",
    version: "0.1",
}];
const REQUIRES: &[&str] = &[HistoryStore::NAME, <dyn BlobStore>::NAME];

#[async_trait::async_trait]
impl Plugin for HistoryBlobStoragePlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "history-blob-storage",
            name: "Store history snapshots in BlobStore",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: DEPS,
            requires: REQUIRES,
            provides: &[],
            features: &[],
            default_enabled: true,
        }
    }

    async fn provide_ports(&self, platform: &mut Platform) -> anyhow::Result<()> {
        let history = platform
            .get::<HistoryStore>()
            .context("Connect HistoryPlugin first")?;
        let blobs = platform
            .get::<dyn BlobStore>()
            .context("Connect a BlobStore provider first")?;
        history.use_blob_storage(blobs)
    }

    fn routes(&self) -> axum::Router<svod_kernel::AppState> {
        axum::Router::new()
    }
}

impl Plugin for HistoryArchivePlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "history-archive",
            name: "Copy history snapshots to archive",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: DEPS,
            requires: REQUIRES,
            provides: &[],
            features: &[],
            default_enabled: true,
        }
    }

    fn routes(&self) -> axum::Router<svod_kernel::AppState> {
        api::archive_routes()
    }

    fn openapi(&self) -> Option<utoipa::openapi::OpenApi> {
        Some(api::ArchiveDoc::openapi())
    }
}

pub(super) fn payload_key(key: StreamKey, id: Uuid) -> String {
    format!(
        "history/v1/{}/{}/samples/{id}.json",
        key.instance, key.stream
    )
}

pub(super) async fn archive(
    store: &dyn BlobStore,
    key: StreamKey,
    sample: &Sample,
) -> ApiResult<String> {
    let object = format!(
        "history/v1/{}/{}/archive/{}.json",
        key.instance, key.stream, sample.id
    );
    let bytes = serde_json::to_vec(sample).map_err(internal)?;
    if let Some(existing) = store.get_bytes(&object).await? {
        if existing != bytes {
            return Err(AppError::Conflict(
                "Archive key is already used by different content".into(),
            ));
        }
    } else {
        store
            .put_bytes(&object, "application/json", None, bytes)
            .await?;
    }
    Ok(object)
}
