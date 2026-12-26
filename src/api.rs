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
use svod_plugin_host::{Connection, HistoryAccess, Registry, Snapshot};
use svod_plugin_rbac::authorize;
use utoipa::{OpenApi, ToSchema};

use crate::{
    blobs,
    schedule::{Completeness, Gap},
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
    components(schemas(Mode, Policy, Range, Page, Sample, Completeness, Gap))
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
    #[schema(value_type = std::collections::BTreeMap<String, Value>)]
    args: Value,
    #[schema(minimum = 1)]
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
    #[schema(value_type = std::collections::BTreeMap<String, Value>)]
    pub args: Value,
    pub mode: Mode,
    /// Required for interval mode; otherwise omit or set to null.
    #[schema(minimum = 1, maximum = 31_536_000)]
    pub interval_seconds: Option<i32>,
    /// Expire samples and gap records after this many seconds. Omit or set null to retain indefinitely.
    #[schema(minimum = 1, maximum = 315_360_000)]
    pub retention_seconds: Option<i32>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct Range {
    #[schema(value_type = std::collections::BTreeMap<String, Value>)]
    pub args: Value,
    #[schema(minimum = 0, maximum = 253_402_300_800_000_i64)]
    pub from_ms: Option<i64>,
    #[schema(minimum = 0, maximum = 253_402_300_800_000_i64)]
    pub until_ms: Option<i64>,
    #[schema(minimum = 1)]
    pub before: Option<i64>,
    #[schema(minimum = 1, maximum = 20)]
    pub limit: Option<i32>,
}

#[derive(Serialize, ToSchema)]
struct Page {
    #[schema(value_type = Mode)]
    mode: String,
    #[schema(required = true)]
    interval_seconds: Option<i32>,
    completeness: Completeness,
    samples: Vec<Sample>,
    #[schema(required = true)]
    next_before: Option<i64>,
}

type Target = (String, String, String);

async fn resolve(
    state: &AppState,
    user: &AuthUser,
    (id, name, variant): Target,
    args: &Value,
    manage: bool,
) -> ApiResult<(Arc<Snapshot>, Arc<Connection>, usize, HistoryAccess)> {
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
        .position(|q| conn.allows_history(q) && q.name == name && q.variant == variant)
        .ok_or(AppError::NotFound)?;
    let query = &conn.queries[idx];
    let access = conn
        .history_access(state, &snapshot, query, Some(user))
        .await?;
    query.validate_args(args)?;
    Ok((snapshot, conn, idx, access))
}

#[utoipa::path(put,path="/api/v1/history/{id}/{name}/{variant}",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)),request_body=Policy,
    responses((status=204,description="Write mode set"),(status=400),(status=401),(status=403),(status=404),(status=409)))]
async fn configure(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(policy): Json<Policy>,
) -> ApiResult<StatusCode> {
    let (_, conn, index, access) = resolve(&state, &user, target, &policy.args, true).await?;
    match (&policy.mode, policy.interval_seconds) {
        (Mode::Interval, Some(1..=31_536_000))
        | (Mode::Off | Mode::Snapshot | Mode::Update, None) => (),
        _ => {
            return Err(AppError::BadRequest(
                "interval_seconds is only required for interval, from 1 to 31536000 seconds".into(),
            ));
        }
    }
    if policy
        .retention_seconds
        .is_some_and(|secs| !(1..=315_360_000).contains(&secs))
    {
        return Err(AppError::BadRequest(
            "retention_seconds: 1 to 315360000 seconds".into(),
        ));
    }
    let history = state.require::<HistoryStore>();
    store::configure(
        &history.pool,
        conn.instance,
        &conn.queries[index],
        access.scope(),
        policy,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(post,path="/api/v1/history/{id}/{name}/{variant}/snapshot",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)),
    request_body(content=std::collections::BTreeMap<String, Value>,content_type="application/json"),
    responses((status=201,description="Manual snapshot ID",body=i64,content_type="application/json"),
        (status=429,body=svod_kernel::error::ErrorBody,headers(("Retry-After"=u32))),
        (status=400),(status=401),(status=403),(status=404),(status=409),(status=502),(status=503)))]
async fn snapshot(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(args): Json<Value>,
) -> ApiResult<(StatusCode, Json<i64>)> {
    let (snapshot, conn, index, access) = resolve(&state, &user, target, &args, true).await?;
    let query = &conn.queries[index];
    let history = state.require::<HistoryStore>();
    let stream = store::stream(&history.pool, conn.instance, query, access.scope(), &args)
        .await?
        .filter(|s| s.mode == "snapshot")
        .ok_or_else(|| {
            AppError::Conflict("Snapshot mode is not enabled for these arguments".into())
        })?;
    let rows = conn.sample(&state, Some(&user), query, &args).await?;
    if !access.is_current(&state, &snapshot).await? {
        return Err(AppError::Conflict("Connections or bindings changed".into()));
    }
    let key = StreamKey {
        instance: conn.instance,
        stream: stream.id,
    };
    let saved = history
        .append(key, stream.revision, &conn.version, &rows, None)
        .await?
        .ok_or_else(|| AppError::Conflict("History mode changed".into()))?;
    Ok((StatusCode::CREATED, Json(saved)))
}

#[utoipa::path(post,path="/api/v1/history/{id}/{name}/{variant}/read",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)), request_body=Range,
    responses((status=200,description="Snapshots from newest to oldest in [from_ms, until_ms)",body=Page,headers(("Cache-Control"=String))),
        (status=400),(status=401),(status=403),(status=404),(status=409),(status=502),(status=503)))]
async fn read(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(range): Json<Range>,
) -> ApiResult<impl IntoResponse> {
    let (snapshot, conn, index, access) =
        resolve(&state, &user, target, &range.args, false).await?;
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
            "Check the time range, before, and limit 1..20".into(),
        ));
    }
    let history = state.require::<HistoryStore>();
    let stream = store::stream(
        &history.pool,
        conn.instance,
        &conn.queries[index],
        access.scope(),
        &range.args,
    )
    .await?
    .ok_or(AppError::NotFound)?;
    let key = StreamKey {
        instance: conn.instance,
        stream: stream.id,
    };
    let completeness = history.completeness(key, &range).await?;
    let (samples, next_before) = history.samples(key, &range, limit).await?;
    if !access.is_current(&state, &snapshot).await? {
        return Err(AppError::Conflict("Connections or bindings changed".into()));
    }
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(Page {
            mode: stream.mode,
            interval_seconds: stream.interval_seconds,
            completeness,
            samples,
            next_before,
        }),
    ))
}

#[utoipa::path(post,path="/api/v1/history/{id}/{name}/{variant}/archive",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)), request_body=ArchiveRequest,
    responses((status=200,description="Archive object key in BlobStore",body=ArchiveReceipt,headers(("Cache-Control"=String))),(status=400),(status=401),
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
    let (snapshot, conn, index, access) =
        resolve(&state, &user, target, &request.args, false).await?;
    if request.sample_id <= 0 {
        return Err(AppError::BadRequest("sample_id must be positive".into()));
    }
    let history = state.require::<HistoryStore>();
    let stream = store::stream(
        &history.pool,
        conn.instance,
        &conn.queries[index],
        access.scope(),
        &request.args,
    )
    .await?
    .ok_or(AppError::NotFound)?;
    let key = StreamKey {
        instance: conn.instance,
        stream: stream.id,
    };
    let sample = history.sample(key, request.sample_id).await?;
    if !access.is_current(&state, &snapshot).await? {
        return Err(AppError::Conflict("Connections or bindings changed".into()));
    }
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
    fn snapshot_returns_json_integer_and_page_preserves_nulls() -> anyhow::Result<()> {
        let doc = HistoryPlugin::core()
            .openapi()
            .ok_or_else(|| anyhow::anyhow!("missing history contract"))?;
        let api = serde_json::to_value(doc)?;
        let result = &api["paths"]["/api/v1/history/{id}/{name}/{variant}/snapshot"]["post"]["responses"]
            ["201"]["content"];
        assert_eq!(result["application/json"]["schema"]["type"], "integer");
        assert!(result.get("text/plain").is_none());

        let page = super::Page {
            mode: "snapshot".into(),
            interval_seconds: None,
            completeness: Default::default(),
            samples: Vec::new(),
            next_before: None,
        };
        let page = serde_json::to_value(page)?;
        let required = api["components"]["schemas"]["Page"]["required"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("missing required history page fields"))?;
        for field in ["interval_seconds", "next_before"] {
            assert_eq!(page.get(field), Some(&serde_json::Value::Null));
            assert!(required.iter().any(|name| name == field));
        }
        assert_eq!(page["completeness"]["complete"], false);
        assert!(api["components"]["schemas"]["Completeness"]["properties"]["gaps"].is_object());
        Ok(())
    }

    #[test]
    fn only_archive_plugin_exposes_archive_operation() -> anyhow::Result<()> {
        let base = "/api/v1/history/{id}/{name}/{variant}";
        let archive = format!("{base}/archive");
        let core = HistoryPlugin::core()
            .openapi()
            .ok_or_else(|| anyhow::anyhow!("No history schema"))?;
        assert!(core.paths.paths.contains_key(&format!("{base}/read")));
        assert!(!core.paths.paths.contains_key(&archive));
        assert!(HistoryBlobStoragePlugin.openapi().is_none());
        let optional = HistoryArchivePlugin
            .openapi()
            .ok_or_else(|| anyhow::anyhow!("No archive schema"))?;
        assert!(optional.paths.paths.contains_key(&archive));
        assert!(!optional.paths.paths.contains_key(&format!("{base}/read")));
        Ok(())
    }
}
