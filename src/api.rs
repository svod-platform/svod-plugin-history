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
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    session::CurrentUser,
};
use svod_plugin_host::{Connection, Registry};
use svod_plugin_rbac::authorize;
use utoipa::{OpenApi, ToSchema};

use crate::store::{self, Sample};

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
) -> ApiResult<(Arc<Connection>, usize)> {
    authorize(state, user, "queries.execute", &id).await?;
    if manage {
        if !user.can(caps::ADMIN) {
            return Err(AppError::Forbidden);
        }
    } else {
        authorize(state, user, "history.read", &id).await?;
    }
    let conn = state
        .require::<Registry>()
        .snapshot()
        .connections
        .get(&id)
        .cloned()
        .ok_or(AppError::NotFound)?;
    let idx = conn
        .queries
        .iter()
        .position(|q| q.publish && q.name == name && q.variant == variant)
        .ok_or(AppError::NotFound)?;
    conn.queries[idx].validate_args(args)?;
    Ok((conn, idx))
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
    let (conn, index) = resolve(&state, &user, target, &policy.args, true).await?;
    match (&policy.mode, policy.interval_seconds) {
        (Mode::Interval, Some(1..=31_536_000))
        | (Mode::Off | Mode::Snapshot | Mode::Update, None) => (),
        _ => {
            return Err(AppError::BadRequest(
                "interval_seconds нужен только для interval, от 1 до 31536000 секунд".into(),
            ));
        }
    }
    store::configure(&store::pool(&state)?, &conn, &conn.queries[index], policy).await?;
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
    let (conn, index) = resolve(&state, &user, target, &args, true).await?;
    let query = &conn.queries[index];
    let pool = store::pool(&state)?;
    let stream = store::stream(&pool, &conn, query, &args)
        .await?
        .filter(|s| s.mode == "snapshot")
        .ok_or_else(|| {
            AppError::Conflict("Для этих аргументов не включён режим snapshot".into())
        })?;
    let rows = conn.sample(query, &args).await?;
    let saved = store::append(&pool, stream.id, stream.revision, &conn.version, &rows)
        .await?
        .ok_or_else(|| AppError::Conflict("Режим истории изменился".into()))?;
    Ok((StatusCode::CREATED, Json(saved)))
}

#[utoipa::path(post,path="/api/v1/history/{id}/{name}/{variant}/read",tag="History",
    params(("id"=String,Path),("name"=String,Path),("variant"=String,Path)), request_body=Range,
    responses((status=200,description="Снимки от новых к старым в [from_ms, until_ms)",body=Page),(status=400),(status=401),(status=403),(status=404)))]
async fn read(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(target): Path<Target>,
    Json(range): Json<Range>,
) -> ApiResult<impl IntoResponse> {
    let (conn, index) = resolve(&state, &user, target, &range.args, false).await?;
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
    let pool = store::pool(&state)?;
    let stream = store::stream(&pool, &conn, &conn.queries[index], &range.args)
        .await?
        .ok_or(AppError::NotFound)?;
    let mut samples = store::samples(&pool, stream.id, &range, limit + 1).await?;
    let next_before = if samples.len() > limit as usize {
        samples.pop();
        samples.last().map(|sample| sample.id)
    } else {
        None
    };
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
