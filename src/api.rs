use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{StatusCode, header},
    response::IntoResponse,
    routing::{post, put},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use svod_kernel::{
    AppState,
    authz::caps,
    blobs::BlobStore,
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    session::CurrentUser,
};
use svod_plugin_host::{Connection, Registry, Snapshot};
use svod_plugin_rbac::authorize;
use utoipa::{OpenApi, ToSchema};

use crate::{
    blobs,
    store::{self, HistoryStore, Sample, StreamKey},
};

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/history/{id}/{name}/{variant}", put(configure))
        .route("/history/{id}/{name}/{variant}/snapshot", post(snapshot))
        .route("/history/{id}/{name}/{variant}/read", post(read))
}

#[derive(OpenApi)]
#[openapi(
    paths(configure, snapshot, read),
    components(schemas(Mode, Policy, Range, Page, Sample))
)]
pub(super) struct Doc;

pub(super) fn archive_routes() -> Router<AppState> {
    Router::new().route("/history/{id}/{name}/{variant}/archive", post(archive))
}

#[derive(OpenApi)]
#[openapi(paths(archive), components(schemas(ArchiveRequest, ArchiveReceipt)))]
pub(super) struct ArchiveDoc;

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct ArchiveRequest {
    args: Value,
    sample_id: i64,
}

#[derive(Serialize, ToSchema)]
struct ArchiveReceipt {
    key: String,
}

#[derive(Deserialize, ToSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Mode {
    Off,
    Snapshot,
    Update,
    Interval,
}

impl Mode {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Snapshot => "snapshot",
            Self::Update => "update",
            Self::Interval => "interval",
        }
    }
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    pub args: Value,
    pub mode: Mode,
    pub interval_seconds: Option<i32>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct Range {
    pub args: Value,
    pub from_ms: Option<i64>,
    pub until_ms: Option<i64>,
    pub before: Option<i64>,
    pub limit: Option<i32>,
}

#[derive(Serialize, ToSchema)]
struct Page {
    mode: String,
    interval_seconds: Option<i32>,
    samples: Vec<Sample>,
    next_before: Option<i64>,
}

type Target = (String, String, String);

async fn resolve(
    state: &AppState,
    user: &AuthUser,
    (id, name, variant): Target,
    args: &Value,
    manage: bool,
) -> ApiResult<(Arc<Snapshot>, Arc<Connection>, usize, Value)> {
    authorize(state, user, "queries.execute", &id).await?;
    if manage {
        if !user.can(caps::ADMIN) {
            return Err(AppError::Forbidden);
        }
    } else {
        authorize(state, user, "history.read", &id).await?;
    }
    let registry = state.require::<Registry>();
    let snapshot = registry.snapshot();
    let conn = snapshot
        .connections
        .get(&id)
        .cloned()
        .ok_or(AppError::NotFound)?;
    let idx = conn
        .queries
        .iter()
        .position(|q| q.publish && q.name == name && q.variant == variant)
        .ok_or(AppError::NotFound)?;
    let query = conn
        .authorize_query(state, user, &conn.queries[idx])
        .await?;
    let dependencies = conn.history_dependencies(&snapshot)?;
    for (dependency, target) in &dependencies {
        dependency.authorize_query(state, user, target).await?;
    }
    query.validate_args(args)?;
    if !Arc::ptr_eq(&snapshot, &registry.snapshot()) {
        return Err(AppError::Conflict("Подключения изменились".into()));
    }
    let scope = store::access_scope(&conn, query, dependencies)?;
    Ok((snapshot, conn, idx, scope))
}

#[utoipa::path(put,path="/api/v1/history/{id}/{name}/{variant}",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)),request_body=Policy,
    responses((status=204,description="Режим записи установлен"),(status=400),(status=401),(status=403),(status=404),(status=409)))]
async fn configure(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(policy): Json<Policy>,
) -> ApiResult<StatusCode> {
    let (_, conn, index, scope) = resolve(&state, &user, target, &policy.args, true).await?;
    match (&policy.mode, policy.interval_seconds) {
        (Mode::Interval, Some(1..=31_536_000))
        | (Mode::Off | Mode::Snapshot | Mode::Update, None) => (),
        _ => {
            return Err(AppError::BadRequest(
                "interval_seconds нужен только для interval, от 1 до 31536000 секунд".into(),
            ));
        }
    }
    let history = state.require::<HistoryStore>();
    store::configure(
        &history.pool,
        conn.instance,
        &conn.queries[index],
        &scope,
        policy,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(post,path="/api/v1/history/{id}/{name}/{variant}/snapshot",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)), request_body=Object,
    responses((status=201,description="ID ручного снимка",body=i64),(status=400),(status=401),(status=403),(status=404),(status=409),(status=502),(status=503)))]
async fn snapshot(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(args): Json<Value>,
) -> ApiResult<(StatusCode, Json<i64>)> {
    let (snapshot, conn, index, scope) = resolve(&state, &user, target, &args, true).await?;
    let query = &conn.queries[index];
    let history = state.require::<HistoryStore>();
    let stream = store::stream(&history.pool, conn.instance, query, &scope, &args)
        .await?
        .filter(|s| s.mode == "snapshot")
        .ok_or_else(|| {
            AppError::Conflict("Для этих аргументов не включён режим snapshot".into())
        })?;
    let rows = conn.sample(&state, Some(&user), query, &args).await?;
    if !Arc::ptr_eq(&snapshot, &state.require::<Registry>().snapshot()) {
        return Err(AppError::Conflict("Подключения изменились".into()));
    }
    let key = StreamKey {
        instance: conn.instance,
        stream: stream.id,
    };
    let saved = history
        .append(key, stream.revision, &conn.version, &rows, false)
        .await?
        .ok_or_else(|| AppError::Conflict("Режим истории изменился".into()))?;
    Ok((StatusCode::CREATED, Json(saved)))
}

#[utoipa::path(post,path="/api/v1/history/{id}/{name}/{variant}/read",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)), request_body=Range,
    responses((status=200,description="Снимки от новых к старым в [from_ms, until_ms)",body=Page),(status=400),(status=401),(status=403),(status=404),(status=502),(status=503)))]
async fn read(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(range): Json<Range>,
) -> ApiResult<impl IntoResponse> {
    let (_, conn, index, scope) = resolve(&state, &user, target, &range.args, false).await?;
    let limit = range.limit.unwrap_or(10);
    if !(1..=20).contains(&limit)
        || range.before.is_some_and(|id| id <= 0)
        || [range.from_ms, range.until_ms]
            .into_iter()
            .flatten()
            .any(|t| !(0..=253402300800000).contains(&t))
        || matches!((range.from_ms,range.until_ms),(Some(a),Some(b)) if a>=b)
    {
        return Err(AppError::BadRequest(
            "Проверьте границы времени, before и лимит 1..20".into(),
        ));
    }
    let history = state.require::<HistoryStore>();
    let stream = store::stream(
        &history.pool,
        conn.instance,
        &conn.queries[index],
        &scope,
        &range.args,
    )
    .await?
    .ok_or(AppError::NotFound)?;
    let key = StreamKey {
        instance: conn.instance,
        stream: stream.id,
    };
    let (samples, next_before) = history.samples(key, &range, limit).await?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(Page {
            mode: stream.mode,
            interval_seconds: stream.interval_seconds,
            samples,
            next_before,
        }),
    ))
}

#[utoipa::path(post,path="/api/v1/history/{id}/{name}/{variant}/archive",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)), request_body=ArchiveRequest,
    responses((status=200,description="Ключ архивной копии в BlobStore",body=ArchiveReceipt),(status=400),(status=401),
        (status=403),(status=404),(status=409),(status=502),(status=503)))]
async fn archive(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(request): Json<ArchiveRequest>,
) -> ApiResult<impl IntoResponse> {
    if !user.can(caps::ADMIN) {
        return Err(AppError::Forbidden);
    }
    let (_, conn, index, scope) = resolve(&state, &user, target, &request.args, false).await?;
    if request.sample_id <= 0 {
        return Err(AppError::BadRequest(
            "sample_id должен быть положительным".into(),
        ));
    }
    let history = state.require::<HistoryStore>();
    let stream = store::stream(
        &history.pool,
        conn.instance,
        &conn.queries[index],
        &scope,
        &request.args,
    )
    .await?
    .ok_or(AppError::NotFound)?;
    let key = StreamKey {
        instance: conn.instance,
        stream: stream.id,
    };
    let sample = history.sample(key, request.sample_id).await?;
    let object = blobs::archive(state.require::<dyn BlobStore>().as_ref(), key, &sample).await?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(ArchiveReceipt { key: object }),
    ))
}

#[cfg(test)]
mod tests {
    use crate::{HistoryArchivePlugin, HistoryBlobStoragePlugin, HistoryPlugin};
    use svod_kernel::plugin::Plugin;

    #[test]
    fn only_archive_plugin_exposes_archive_operation() -> anyhow::Result<()> {
        let base = "/api/v1/history/{id}/{name}/{variant}";
        let archive = format!("{base}/archive");
        let core = HistoryPlugin::core()
            .openapi()
            .ok_or_else(|| anyhow::anyhow!("Нет схемы истории"))?;
        assert!(core.paths.paths.contains_key(&format!("{base}/read")));
        assert!(!core.paths.paths.contains_key(&archive));
        assert!(HistoryBlobStoragePlugin.openapi().is_none());
        let optional = HistoryArchivePlugin
            .openapi()
            .ok_or_else(|| anyhow::anyhow!("Нет схемы архива"))?;
        assert!(optional.paths.paths.contains_key(&archive));
        assert!(!optional.paths.paths.contains_key(&format!("{base}/read")));
        Ok(())
    }
}
