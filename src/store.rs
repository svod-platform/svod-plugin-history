use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use diesel::{
    QueryResult, QueryableByName, sql_query,
    sql_types::{Array, BigInt, Bool, Integer, Jsonb, Nullable, Text, Uuid as SqlUuid},
};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde::Serialize;
use serde_json::Value;
use svod_kernel::{
    AppState,
    blobs::BlobStore,
    error::{ApiResult, AppError},
    storage::{PgPool, internal},
};
use svod_plugin_host::{Connection, HistoryAccess, Query, Registry};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    api::{Policy, Range},
    blobs,
    schedule::{self, Due, take_due},
};

pub(super) struct HistoryStore {
    pub(super) pool: PgPool,
    blobs: OnceLock<Arc<dyn BlobStore>>,
}

svod_kernel::port!(HistoryStore, "HistoryStore");

impl HistoryStore {
    pub(super) fn new(pool: PgPool) -> Self {
        Self {
            pool,
            blobs: OnceLock::new(),
        }
    }

    pub(super) fn blob_storage(&self) -> Option<&dyn BlobStore> {
        self.blobs.get().map(Arc::as_ref)
    }

    pub(super) fn use_blob_storage(&self, blobs: Arc<dyn BlobStore>) -> anyhow::Result<()> {
        self.blobs
            .set(blobs)
            .map_err(|_| anyhow::anyhow!("History storage is already configured"))
    }
}

#[derive(Clone, Copy)]
pub(super) struct StreamKey {
    pub instance: Uuid,
    pub stream: Uuid,
}

#[derive(QueryableByName)]
pub(super) struct Stream {
    #[diesel(sql_type = SqlUuid)]
    pub id: Uuid,
    #[diesel(sql_type = SqlUuid)]
    pub revision: Uuid,
    #[diesel(sql_type = Text)]
    pub mode: String,
    #[diesel(sql_type = Nullable<Integer>)]
    pub interval_seconds: Option<i32>,
}

pub(super) async fn configure(
    pool: &PgPool,
    instance: Uuid,
    query: &Query,
    scope: &Value,
    policy: Policy,
) -> ApiResult<()> {
    let mode = policy.mode.name();
    let count = sql_query("INSERT INTO query_history_streams AS s(instance,operation,variant,contract,args,mode,interval_seconds,next_at,retention_seconds,tracked_since,access_scope)
        VALUES ($1,$2,$3,$4,$5,$6,$7,now()+make_interval(secs => $7::integer),$8,
            coalesce(now()+make_interval(secs => $7::integer),now()),$9)
        ON CONFLICT (instance,operation,variant,contract,(md5(args::text)),(md5(access_scope::text)))
        WHERE access_scope IS NOT NULL DO UPDATE SET
        mode=excluded.mode, interval_seconds=excluded.interval_seconds, retention_seconds=excluded.retention_seconds,
        (next_at,tracked_since,attempts,retry_at,claim_token,revision)=(
            SELECT
                CASE WHEN changed.schedule THEN excluded.next_at ELSE s.next_at END,
                CASE WHEN changed.schedule THEN excluded.tracked_since
                     WHEN s.retention_seconds IS DISTINCT FROM excluded.retention_seconds
                     THEN greatest(statement_timestamp(),s.tracked_since) ELSE s.tracked_since END,
                CASE WHEN changed.schedule THEN 0 ELSE s.attempts END,
                CASE WHEN NOT changed.schedule THEN s.retry_at END,
                CASE WHEN NOT changed.schedule THEN s.claim_token END,
                CASE WHEN changed.schedule THEN gen_random_uuid() ELSE s.revision END
            FROM (VALUES ((s.mode,s.interval_seconds)
                IS DISTINCT FROM (excluded.mode,excluded.interval_seconds))) AS changed(schedule)
        ) WHERE s.args=excluded.args AND s.access_scope=excluded.access_scope")
        .bind::<SqlUuid,_>(instance).bind::<Text,_>(&query.name).bind::<Text,_>(&query.variant)
        .bind::<BigInt,_>(i64::from(query.version)).bind::<Jsonb,_>(policy.args)
        .bind::<Text,_>(mode).bind::<Nullable<Integer>,_>(policy.interval_seconds)
        .bind::<Nullable<Integer>,_>(policy.retention_seconds)
        .bind::<Jsonb,_>(scope)
        .execute(&mut pool.get().await.map_err(internal)?).await.map_err(internal)?;
    if count == 0 {
        return Err(AppError::Conflict("History key conflict".into()));
    }
    Ok(())
}

pub(super) async fn stream(
    pool: &PgPool,
    instance: Uuid,
    query: &Query,
    scope: &Value,
    args: &Value,
) -> ApiResult<Option<Stream>> {
    let mut found = sql_query(
        "SELECT id, revision, mode, interval_seconds FROM query_history_streams
        WHERE instance=$1 AND operation=$2 AND variant=$3 AND contract=$4
        AND md5(args::text)=md5($5::jsonb::text) AND args=$5
        AND md5(access_scope::text)=md5($6::jsonb::text) AND access_scope=$6",
    )
    .bind::<SqlUuid, _>(instance)
    .bind::<Text, _>(&query.name)
    .bind::<Text, _>(&query.variant)
    .bind::<BigInt, _>(i64::from(query.version))
    .bind::<Jsonb, _>(args)
    .bind::<Jsonb, _>(scope)
    .load::<Stream>(&mut pool.get().await.map_err(internal)?)
    .await
    .map_err(internal)?;
    Ok(found.pop())
}

impl HistoryStore {
    pub(super) async fn observe_query(
        &self,
        access: &HistoryAccess,
        conn: &Connection,
        query: &Query,
        args: &Value,
        rows: &[Value],
    ) -> ApiResult<()> {
        if let Some(stream) = stream(&self.pool, conn.instance, query, access.scope(), args).await?
            && stream.mode == "update"
        {
            let key = StreamKey {
                instance: conn.instance,
                stream: stream.id,
            };
            self.append(key, stream.revision, &conn.version, rows, None)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn append(
        &self,
        key: StreamKey,
        revision: Uuid,
        version: &str,
        rows: &[Value],
        scheduled: Option<&Due>,
    ) -> ApiResult<Option<i64>> {
        let rows = serde_json::to_string(rows).map_err(internal)?;
        let payload = if let Some(store) = self.blobs.get() {
            if !self.is_writable(key, revision, &rows).await? {
                return Ok(None);
            }
            let id = Uuid::new_v4();
            let object = blobs::payload_key(key, id);
            store
                .put_bytes(&object, "application/json", None, rows.as_bytes().to_vec())
                .await?;
            Some((store, id, object))
        } else {
            None
        };
        let blob = payload.as_ref().map(|(_, id, _)| *id);
        let saved = {
            let mut db = self.pool.get().await.map_err(internal)?;
            if let Some(task) = scheduled {
                db.transaction(async |db| {
                    if Registry::lock_enabled_instances(db, &[key.instance])
                        .await?
                        .is_empty()
                    {
                        schedule::finish(db, task, Some("query_unavailable")).await?;
                        return Ok(None);
                    }
                    if !schedule::finish(db, task, None).await? {
                        return Ok(None);
                    }
                    append_on(db, key, revision, version, &rows, blob).await
                })
                .await
            } else {
                append_on(&mut db, key, revision, version, &rows, blob).await
            }
        }
        .map_err(internal)?;
        // A database error can leave the write outcome unknown; delete only on a confirmed no-op.
        if saved.is_none()
            && let Some((store, _, object)) = payload
            && let Err(err) = store.delete(&object).await
        {
            tracing::warn!(%object, %err, "Could not delete object without a history record");
        }
        Ok(saved)
    }

    async fn is_writable(&self, key: StreamKey, revision: Uuid, rows: &str) -> ApiResult<bool> {
        #[derive(QueryableByName)]
        struct Writable {
            #[diesel(sql_type = Bool)]
            writable: bool,
        }

        let result = sql_query("SELECT EXISTS (
            SELECT 1 FROM query_history_streams
            WHERE id=$1 AND instance=$2 AND revision=$3 AND mode <> 'off'
            AND (mode <> 'update' OR last_hash IS DISTINCT FROM sha256(convert_to($4::jsonb::text,'UTF8')))
        ) AS writable")
            .bind::<SqlUuid,_>(key.stream).bind::<SqlUuid,_>(key.instance)
            .bind::<SqlUuid,_>(revision).bind::<Text,_>(rows)
            .get_result::<Writable>(&mut self.pool.get().await.map_err(internal)?)
            .await.map_err(internal)?;
        Ok(result.writable)
    }
}

// UPDATE rechecks the revision and contents after locking the row.

async fn append_on(
    db: &mut AsyncPgConnection,
    key: StreamKey,
    revision: Uuid,
    version: &str,
    rows: &str,
    blob: Option<Uuid>,
) -> QueryResult<Option<i64>> {
    #[derive(QueryableByName)]
    struct Saved {
        #[diesel(sql_type=BigInt)]
        id: i64,
    }
    let mut saved = sql_query("WITH data AS (SELECT $4::jsonb AS result, sha256(convert_to($4::jsonb::text,'UTF8')) AS hash),
        changed AS (UPDATE query_history_streams s SET last_hash=data.hash FROM data
            WHERE s.id=$1 AND s.revision=$2 AND s.instance=$5 AND s.mode <> 'off'
            AND (s.mode <> 'update' OR s.last_hash IS DISTINCT FROM data.hash)
            RETURNING s.id,s.mode)
        INSERT INTO query_history_samples(stream,mode,package_version,result,payload_blob)
        SELECT changed.id,changed.mode,$3,CASE WHEN $6::uuid IS NULL THEN data.result END,$6
        FROM changed CROSS JOIN data RETURNING id")
        .bind::<SqlUuid,_>(key.stream).bind::<SqlUuid,_>(revision).bind::<Text,_>(version)
        .bind::<Text,_>(rows).bind::<SqlUuid,_>(key.instance).bind::<Nullable<SqlUuid>,_>(blob)
        .load::<Saved>(db).await?;
    Ok(saved.pop().map(|r| r.id))
}

#[derive(Serialize, ToSchema)]
pub(super) struct Sample {
    pub id: i64,
    captured_ms: i64,
    #[schema(value_type = super::api::Mode)]
    mode: String,
    package_version: String,
    #[schema(value_type = Vec<Value>)]
    rows: Value,
}

impl Sample {
    pub(super) fn into_rows(self) -> ApiResult<svod_plugin_host::HistorySample> {
        let Value::Array(rows) = self.rows else {
            return Err(AppError::BadGateway(
                "Invalid history snapshot format".into(),
            ));
        };
        Ok(svod_plugin_host::HistorySample {
            captured_ms: self.captured_ms,
            rows,
        })
    }
}

#[derive(QueryableByName)]
struct StoredSample {
    #[diesel(sql_type=BigInt)]
    id: i64,
    #[diesel(sql_type=BigInt)]
    captured_ms: i64,
    #[diesel(sql_type=Text)]
    mode: String,
    #[diesel(sql_type=Text)]
    package_version: String,
    #[diesel(sql_type=Nullable<Jsonb>)]
    result: Option<Value>,
    #[diesel(sql_type=Nullable<SqlUuid>)]
    payload_blob: Option<Uuid>,
}

const SAMPLE_SELECT: &str =
    "SELECT r.id,floor(extract(epoch from r.captured_at)*1000)::bigint AS captured_ms,
        r.mode,r.package_version,r.result,r.payload_blob FROM query_history_samples r
        JOIN query_history_streams s ON s.id=r.stream WHERE r.stream=$1 AND s.instance=$2
        AND (s.retention_seconds IS NULL OR r.captured_at >= statement_timestamp()-make_interval(secs => s.retention_seconds))";

impl HistoryStore {
    async fn hydrate(&self, key: StreamKey, sample: StoredSample) -> ApiResult<Sample> {
        let rows = if let Some(id) = sample.payload_blob {
            let store = self.blobs.get().ok_or_else(|| {
                AppError::NotConfigured("History snapshot storage is not connected".into())
            })?;
            let object = blobs::payload_key(key, id);
            let bytes = store.get_bytes(&object).await?.ok_or_else(|| {
                AppError::BadGateway("History snapshot object not found in storage".into())
            })?;
            let rows: Vec<Value> = serde_json::from_slice(&bytes).map_err(|_| {
                AppError::BadGateway("Storage returned a corrupted history snapshot".into())
            })?;
            Value::Array(rows)
        } else {
            sample
                .result
                .ok_or_else(|| AppError::Internal("History snapshot contains no data".into()))?
        };
        Ok(Sample {
            id: sample.id,
            captured_ms: sample.captured_ms,
            mode: sample.mode,
            package_version: sample.package_version,
            rows,
        })
    }

    pub(super) async fn samples(
        &self,
        key: StreamKey,
        range: &Range,
        limit: i32,
    ) -> ApiResult<(Vec<Sample>, Option<i64>)> {
        let mut stored = sql_query(SAMPLE_SELECT)
            .sql(
                " AND ($3::bigint IS NULL OR r.captured_at >= to_timestamp($3/1000.0))
            AND ($4::bigint IS NULL OR r.captured_at < to_timestamp($4/1000.0))
            AND ($5::bigint IS NULL OR r.id < $5) ORDER BY r.id DESC LIMIT $6",
            )
            .bind::<SqlUuid, _>(key.stream)
            .bind::<SqlUuid, _>(key.instance)
            .bind::<Nullable<BigInt>, _>(range.from_ms)
            .bind::<Nullable<BigInt>, _>(range.until_ms)
            .bind::<Nullable<BigInt>, _>(range.before)
            .bind::<Integer, _>(limit + 1)
            .load::<StoredSample>(&mut self.pool.get().await.map_err(internal)?)
            .await
            .map_err(internal)?;
        let next_before = if stored.len() > limit as usize {
            stored.pop();
            stored.last().map(|sample| sample.id)
        } else {
            None
        };
        let mut samples = Vec::with_capacity(stored.len());
        for sample in stored {
            samples.push(self.hydrate(key, sample).await?);
        }
        Ok((samples, next_before))
    }

    pub(super) async fn sample(&self, key: StreamKey, id: i64) -> ApiResult<Sample> {
        let sample = sql_query(SAMPLE_SELECT)
            .sql(" AND r.id=$3")
            .bind::<SqlUuid, _>(key.stream)
            .bind::<SqlUuid, _>(key.instance)
            .bind::<BigInt, _>(id)
            .load::<StoredSample>(&mut self.pool.get().await.map_err(internal)?)
            .await
            .map_err(internal)?
            .pop()
            .ok_or(AppError::NotFound)?;
        self.hydrate(key, sample).await
    }
}

fn active_instances(registry: &Registry) -> Vec<Uuid> {
    registry
        .snapshot()
        .connections
        .values()
        .map(|connection| connection.instance)
        .collect()
}

pub(super) async fn has_due(state: &AppState) -> ApiResult<bool> {
    #[derive(QueryableByName)]
    struct Check {
        #[diesel(sql_type = Bool)]
        due: bool,
    }
    let candidates = active_instances(&state.require::<Registry>());
    if candidates.is_empty() {
        return Ok(false);
    }
    let history = state.require::<HistoryStore>();
    let mut db = history.pool.get().await.map_err(internal)?;
    let enabled = Registry::enabled_instances(&mut db, &candidates)
        .await
        .map_err(internal)?;
    if enabled.is_empty() {
        return Ok(false);
    }
    let check = sql_query(
        "SELECT EXISTS (SELECT 1 FROM query_history_streams
            WHERE instance=ANY($1) AND mode='interval' AND access_scope IS NOT NULL
                AND next_at<=now() AND (retry_at IS NULL OR retry_at<=now())) AS due",
    )
    .bind::<Array<SqlUuid>, _>(&enabled)
    .get_result::<Check>(&mut db)
    .await
    .map_err(internal)?;
    Ok(check.due)
}

pub(super) async fn poll_due(state: &AppState) -> ApiResult<()> {
    if svod_kernel::runtime::draining() {
        return Ok(());
    }
    let registry = state.require::<Registry>();
    let candidates = active_instances(&registry);
    if candidates.is_empty() {
        return Ok(());
    }
    let history = state.require::<HistoryStore>();
    let tasks = {
        let mut db = history.pool.get().await.map_err(internal)?;
        db.transaction(async |db| {
            let enabled = Registry::lock_enabled_instances(db, &candidates).await?;
            take_due(db, &enabled).await
        })
        .await
        .map_err(internal)?
    };
    if tasks.is_empty() {
        return Ok(());
    }
    let current = registry.snapshot();
    let mut pending = tokio::task::JoinSet::new();
    for task in tasks {
        let conn = current
            .connections
            .values()
            .find(|c| c.instance == task.instance)
            .cloned();
        let history = history.clone();
        let state = state.clone();
        let current = current.clone();
        pending.spawn(async move {
            let Some((conn, query)) = conn.as_ref().and_then(|conn| {
                conn.queries
                    .iter()
                    .find(|q| {
                        conn.allows_history(q)
                            && q.name == task.operation
                            && q.variant == task.variant
                            && i64::from(q.version) == task.contract
                    })
                    .map(|query| (conn, query))
            }) else {
                return schedule::failure(&history, &task, "query_unavailable", false).await;
            };
            let result = tokio::time::timeout(Duration::from_secs(60), async {
                let access = match conn.history_access(&state, &current, query, None).await {
                    Ok(access) => access,
                    Err(AppError::NotFound) => {
                        schedule::failure(&history, &task, "query_unavailable", false).await?;
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                if access.scope() != &task.access_scope {
                    schedule::failure(&history, &task, "access_scope_changed", false).await?;
                    return Ok(None);
                }
                let rows = conn.sample(&state, None, query, &task.args).await?;
                if !access.is_current(&state, &current).await? {
                    schedule::failure(&history, &task, "query_unavailable", true).await?;
                    return Ok(None);
                }
                let key = StreamKey {
                    instance: task.instance,
                    stream: task.id,
                };
                history
                    .append(key, task.revision, &conn.version, &rows, Some(&task))
                    .await
            })
            .await;
            match result {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(err)) => {
                    tracing::warn!(stream=%task.id,%err,"Could not write scheduled snapshot");
                    schedule::failure(&history, &task, "poll_failed", true).await
                }
                Err(_) => schedule::failure(&history, &task, "poll_timeout", true).await,
            }
        });
    }
    let mut failure = None;
    while let Some(outcome) = pending.join_next().await {
        if let Err(err) = outcome.map_err(internal).and_then(|result| result) {
            failure = Some(err);
        }
    }
    failure.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashMap,
        sync::atomic::{AtomicBool, Ordering},
    };

    use diesel::ConnectionError;
    use diesel_async::{
        SimpleAsyncConnection,
        pooled_connection::{AsyncDieselConnectionManager, ManagerConfig},
    };
    use serde_json::json;
    use svod_kernel::{blobs::BlobMeta, migrations::Migration};
    use tokio::sync::Mutex;

    use crate::MIGRATIONS;

    async fn temporary_history(migrations: &[Migration]) -> anyhow::Result<HistoryStore> {
        let mut config = ManagerConfig::default();
        config.custom_setup = Box::new(|url| {
            let url = url.to_owned();
            Box::pin(async move {
                let mut db = AsyncPgConnection::establish(&url).await?;
                db.batch_execute("SET search_path = pg_temp")
                    .await
                    .map_err(ConnectionError::CouldntSetupConfiguration)?;
                Ok(db)
            })
        });
        let manager = AsyncDieselConnectionManager::new_with_config(
            std::env::var("SVOD_TEST_DATABASE_URL")?,
            config,
        );
        let pool = PgPool::builder(manager).max_size(1).build()?;
        let history = HistoryStore::new(pool);
        migrate(&history, migrations).await?;
        Ok(history)
    }

    async fn migrate(history: &HistoryStore, migrations: &[Migration]) -> anyhow::Result<()> {
        let mut db = history.pool.get().await?;
        for migration in migrations {
            db.batch_execute(&migration.sql.replace("CREATE TABLE", "CREATE TEMP TABLE"))
                .await?;
        }
        Ok(())
    }

    async fn update_stream(
        history: &HistoryStore,
        variant: &str,
    ) -> anyhow::Result<(StreamKey, Stream)> {
        let instance = Uuid::new_v4();
        let stream = sql_query("INSERT INTO pg_temp.query_history_streams(instance,operation,variant,contract,args,mode)
            VALUES($1,'stats',$2,1,'{}','update') RETURNING id,revision,mode,interval_seconds")
            .bind::<SqlUuid, _>(instance).bind::<Text, _>(variant)
            .get_result::<Stream>(&mut history.pool.get().await?).await?;
        Ok((
            StreamKey {
                instance,
                stream: stream.id,
            },
            stream,
        ))
    }

    fn all_samples() -> Range {
        Range {
            args: json!({}),
            before: None,
            from_ms: None,
            until_ms: None,
            limit: None,
        }
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn claims_only_enabled_streams_in_bounded_batches() -> anyhow::Result<()> {
        let history = temporary_history(MIGRATIONS).await?;
        let mut db = history.pool.get().await?;
        let active = Uuid::new_v4();
        let stale = Uuid::new_v4();
        sql_query("INSERT INTO query_history_streams(instance,operation,variant,contract,args,mode,interval_seconds,next_at,access_scope)
            SELECT $1::uuid,'stats',i::text,1,'{}'::jsonb,'interval',3600,now()-make_interval(secs => i),'{}'::jsonb
            FROM generate_series(1,9) AS i
            UNION ALL SELECT $2::uuid,'stats','old',1,'{}'::jsonb,'interval',3600,now()-interval '1 day','{}'::jsonb
            UNION ALL SELECT $1::uuid,'stats','legacy',1,'{}'::jsonb,'interval',3600,now()-interval '1 day',NULL")
            .bind::<SqlUuid, _>(active)
            .bind::<SqlUuid, _>(stale)
            .execute(&mut db)
            .await?;

        let first = take_due(&mut db, &[active]).await?;
        assert_eq!(first.len(), 8);
        assert!(
            first
                .iter()
                .all(|task| task.instance == active && task.variant != "1")
        );
        let second = take_due(&mut db, &[active]).await?;
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].variant, "1");
        assert!(take_due(&mut db, &[active]).await?.is_empty());
        let stale_due = take_due(&mut db, &[stale]).await?;
        assert_eq!(stale_due.len(), 1);
        assert_eq!(stale_due[0].variant, "old");
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn records_missed_windows_and_fences_retries_after_worker_loss() -> anyhow::Result<()> {
        let history = temporary_history(MIGRATIONS).await?;
        let instance = Uuid::new_v4();
        let query = serde_json::from_value(json!({
            "name": "stats", "variant": "daily", "version": 1, "fields": {}
        }))?;
        let scope = json!({"source": [instance, []]});
        let policy = |retention_seconds| Policy {
            args: json!({}),
            mode: crate::api::Mode::Interval,
            interval_seconds: Some(600),
            retention_seconds: Some(retention_seconds),
        };
        configure(&history.pool, instance, &query, &scope, policy(3600)).await?;
        let first = {
            let mut db = history.pool.get().await?;
            sql_query(
                "UPDATE query_history_streams SET next_at=now()-interval '31 minutes',
                tracked_since=now()-interval '31 minutes'",
            )
            .execute(&mut db)
            .await?;
            take_due(&mut db, &[instance])
                .await?
                .pop()
                .ok_or_else(|| anyhow::anyhow!("first claim missing"))?
        };
        configure(&history.pool, instance, &query, &scope, policy(7200)).await?;
        let mut db = history.pool.get().await?;
        assert!(take_due(&mut db, &[instance]).await?.is_empty());
        sql_query("UPDATE query_history_streams SET retry_at=now()")
            .execute(&mut db)
            .await?;
        let second = take_due(&mut db, &[instance])
            .await?
            .pop()
            .ok_or_else(|| anyhow::anyhow!("retry missing"))?;
        assert!(!schedule::finish(&mut db, &first, None).await?);
        sql_query("UPDATE query_history_streams SET retry_at=now()")
            .execute(&mut db)
            .await?;
        let third = take_due(&mut db, &[instance])
            .await?
            .pop()
            .ok_or_else(|| anyhow::anyhow!("last retry missing"))?;
        sql_query("UPDATE query_history_streams SET retry_at=now()")
            .execute(&mut db)
            .await?;
        let next = db
            .transaction(async |db| take_due(db, &[instance]).await)
            .await?;
        assert!(next.is_empty());
        assert!(!schedule::finish(&mut db, &second, None).await?);
        assert!(!schedule::finish(&mut db, &third, None).await?);
        #[derive(QueryableByName)]
        struct Cause {
            #[diesel(sql_type=Text)]
            reason: String,
        }
        let reasons = sql_query("SELECT reason FROM query_history_intervals ORDER BY starts_at")
            .load::<Cause>(&mut db)
            .await?;
        assert_eq!(
            reasons
                .into_iter()
                .map(|row| row.reason)
                .collect::<Vec<_>>(),
            ["missed", "worker_lost"]
        );
        drop(db);
        let key = StreamKey {
            instance,
            stream: first.id,
        };
        let report = serde_json::to_value(history.completeness(key, &all_samples()).await?)?;
        assert_eq!(report["complete"], false);
        assert_eq!(report["gaps"][0]["reason"], "worker_lost");
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn history_is_scoped_to_the_effective_access_contract() -> anyhow::Result<()> {
        use crate::api::Mode;

        // The scheduling release already applied its schema before main added access scopes.
        let history = temporary_history(&[MIGRATIONS[0], MIGRATIONS[1], MIGRATIONS[3]]).await?;
        let (legacy_key, legacy) = update_stream(&history, "day").await?;
        let legacy_id = history
            .append(legacy_key, legacy.revision, "1.0.0", &[], None)
            .await?
            .ok_or(AppError::NotFound)?;
        migrate(&history, &MIGRATIONS[2..3]).await?;
        let instance = legacy_key.instance;
        let query = serde_json::from_value(json!({
            "name": "stats", "variant": "day", "version": 1, "fields": {}
        }))?;
        let args = json!({});
        let dependency = Uuid::new_v4();
        let original = json!({"source": [instance, []], "dependency": [dependency, ["data.read"]]});
        let changed = json!({"source": [instance, []]});
        assert_eq!(history.sample(legacy_key, legacy_id).await?.id, legacy_id);
        assert!(
            stream(&history.pool, instance, &query, &original, &args)
                .await?
                .is_none()
        );
        let policy = || Policy {
            args: args.clone(),
            mode: Mode::Snapshot,
            interval_seconds: None,
            retention_seconds: None,
        };
        configure(&history.pool, instance, &query, &original, policy()).await?;
        let old = stream(&history.pool, instance, &query, &original, &args)
            .await?
            .ok_or(AppError::NotFound)?;
        let key = StreamKey {
            instance,
            stream: old.id,
        };
        let id = history
            .append(key, old.revision, "1.0.0", &[], None)
            .await?
            .ok_or(AppError::NotFound)?;

        assert!(
            stream(&history.pool, instance, &query, &changed, &args)
                .await?
                .is_none()
        );
        configure(&history.pool, instance, &query, &changed, policy()).await?;
        let new = stream(&history.pool, instance, &query, &changed, &args)
            .await?
            .ok_or(AppError::NotFound)?;
        let new_key = StreamKey {
            instance,
            stream: new.id,
        };
        assert!(
            history
                .samples(new_key, &all_samples(), 10)
                .await?
                .0
                .is_empty()
        );
        assert!(matches!(
            history.sample(new_key, id).await,
            Err(AppError::NotFound)
        ));

        let same_access =
            json!({"dependency": [dependency, ["data.read"]], "source": [instance, []]});
        let same = stream(&history.pool, instance, &query, &same_access, &args)
            .await?
            .ok_or(AppError::NotFound)?;
        let restarted = HistoryStore::new(history.pool.clone());
        let key = StreamKey {
            instance,
            stream: same.id,
        };
        assert_eq!(restarted.sample(key, id).await?.id, id);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn deduplicates_updates_but_keeps_explicit_samples_and_fences_old_polls()
    -> anyhow::Result<()> {
        let history = temporary_history(MIGRATIONS).await?;
        let (key, stream) = update_stream(&history, "day").await?;
        let rows = [json!({"state":"running"})];
        assert!(
            history
                .append(key, stream.revision, "1.0.0", &rows, None)
                .await?
                .is_some()
        );
        assert_eq!(
            history
                .append(key, stream.revision, "1.0.0", &rows, None)
                .await?,
            None
        );
        assert!(
            history
                .append(key, stream.revision, "1.0.0", &[], None)
                .await?
                .is_some()
        );
        let next = sql_query(
            "UPDATE pg_temp.query_history_streams SET mode='snapshot',revision=gen_random_uuid()
            RETURNING id,revision,mode,interval_seconds",
        )
        .get_result::<Stream>(&mut history.pool.get().await?)
        .await?;
        assert_eq!(
            history
                .append(key, stream.revision, "1.0.0", &rows, None)
                .await?,
            None
        );
        for _ in 0..2 {
            assert!(
                history
                    .append(key, next.revision, "1.0.0", &[], None)
                    .await?
                    .is_some()
            );
        }
        let mut page = all_samples();
        let (all, _) = history.samples(key, &page, 10).await?;
        assert_eq!(all.len(), 4);
        assert_eq!(all[0].mode, "snapshot");
        assert_eq!(all[1].mode, "snapshot");
        assert_eq!(all[2].rows, json!([]));
        assert_eq!(all[3].rows, json!(rows));
        page.before = Some(all[2].id);
        assert_eq!(history.samples(key, &page, 1).await?.0[0].id, all[3].id);
        page.until_ms = Some(all[3].captured_ms);
        assert!(history.samples(key, &page, 1).await?.0.is_empty());
        Ok(())
    }

    #[derive(Default)]
    struct MemoryBlobs {
        objects: Mutex<HashMap<String, Vec<u8>>>,
        fail_put: AtomicBool,
    }

    #[async_trait::async_trait]
    impl BlobStore for MemoryBlobs {
        async fn put_bytes(
            &self,
            key: &str,
            content_type: &str,
            filename: Option<&str>,
            bytes: Vec<u8>,
        ) -> ApiResult<BlobMeta> {
            if self.fail_put.load(Ordering::Relaxed) {
                return Err(AppError::BadGateway("Could not write object".into()));
            }
            let size = bytes.len() as u64;
            self.objects.lock().await.insert(key.into(), bytes);
            Ok(BlobMeta {
                key: key.into(),
                size,
                content_type: content_type.into(),
                filename: filename.map(str::to_owned),
            })
        }

        async fn get_bytes(&self, key: &str) -> ApiResult<Option<Vec<u8>>> {
            Ok(self.objects.lock().await.get(key).cloned())
        }

        async fn head(&self, key: &str) -> ApiResult<Option<BlobMeta>> {
            Ok(self.objects.lock().await.get(key).map(|bytes| BlobMeta {
                key: key.into(),
                size: bytes.len() as u64,
                content_type: "application/json".into(),
                filename: None,
            }))
        }

        async fn delete(&self, key: &str) -> ApiResult<bool> {
            Ok(self.objects.lock().await.remove(key).is_some())
        }
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn blob_payloads_keep_legacy_rows_and_scope_reads_after_storage_failures()
    -> anyhow::Result<()> {
        let history = temporary_history(&MIGRATIONS[..1]).await?;
        let (key, stream) = update_stream(&history, "day").await?;
        sql_query(
            "INSERT INTO pg_temp.query_history_samples(stream,mode,package_version,result)
            VALUES($1,'snapshot','1.0.0','[{\"legacy\":true}]')",
        )
        .bind::<SqlUuid, _>(key.stream)
        .execute(&mut history.pool.get().await?)
        .await?;
        migrate(&history, &MIGRATIONS[1..]).await?;
        let store = Arc::new(MemoryBlobs::default());
        history.use_blob_storage(store.clone())?;

        let rows = [json!({"state": "new"})];
        store.fail_put.store(true, Ordering::Relaxed);
        assert!(matches!(
            history
                .append(key, stream.revision, "1.1.0", &rows, None)
                .await,
            Err(AppError::BadGateway(_))
        ));
        assert_eq!(history.samples(key, &all_samples(), 10).await?.0.len(), 1);
        store.fail_put.store(false, Ordering::Relaxed);
        let id = history
            .append(key, stream.revision, "1.1.0", &rows, None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Snapshot was not written after storage was fixed"))?;

        store.fail_put.store(true, Ordering::Relaxed);
        assert_eq!(
            history
                .append(key, stream.revision, "1.1.0", &rows, None)
                .await?,
            None
        );
        let stored = sql_query(SAMPLE_SELECT)
            .sql(" AND r.id=$3")
            .bind::<SqlUuid, _>(key.stream)
            .bind::<SqlUuid, _>(key.instance)
            .bind::<BigInt, _>(id)
            .get_result::<StoredSample>(&mut history.pool.get().await?)
            .await?;
        assert!(stored.result.is_none());
        let blob = stored
            .payload_blob
            .ok_or_else(|| anyhow::anyhow!("No object reference"))?;
        let object = blobs::payload_key(key, blob);
        let (page, next) = history.samples(key, &all_samples(), 1).await?;
        assert_eq!(page[0].rows, json!(rows));
        assert_eq!(next, Some(id));
        let mut older = all_samples();
        older.before = next;
        assert_eq!(
            history.samples(key, &older, 1).await?.0[0].rows,
            json!([{"legacy":true}])
        );

        let (other, _) = update_stream(&history, "other").await?;
        for forbidden in [
            other,
            StreamKey {
                instance: other.instance,
                stream: key.stream,
            },
        ] {
            assert!(matches!(
                history.sample(forbidden, id).await,
                Err(AppError::NotFound)
            ));
            assert!(
                history
                    .samples(forbidden, &all_samples(), 10)
                    .await?
                    .0
                    .is_empty()
            );
        }

        assert!(store.delete(&object).await?);
        assert!(matches!(
            history.sample(key, id).await,
            Err(AppError::BadGateway(_))
        ));
        store.objects.lock().await.insert(object, b"false".to_vec());
        assert!(matches!(
            history.sample(key, id).await,
            Err(AppError::BadGateway(_))
        ));
        assert_eq!(
            history.samples(key, &older, 1).await?.0[0].rows,
            json!([{"legacy":true}])
        );

        let inline = HistoryStore::new(history.pool.clone());
        assert!(matches!(
            inline.sample(key, id).await,
            Err(AppError::NotConfigured(_))
        ));
        let new_inline = inline
            .append(key, stream.revision, "1.2.0", &[], None)
            .await?;
        let (page, next) = history.samples(key, &all_samples(), 1).await?;
        assert_eq!(next, new_inline);
        assert_eq!(page[0].rows, json!([]));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn expired_blob_sample_is_hidden_and_pruned_without_deleting_archive()
    -> anyhow::Result<()> {
        let history = temporary_history(MIGRATIONS).await?;
        let (key, stream) = update_stream(&history, "day").await?;
        let blobs = Arc::new(MemoryBlobs::default());
        history.use_blob_storage(blobs.clone())?;
        let id = history
            .append(key, stream.revision, "1.0", &[], None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("sample not saved"))?;
        let sample = history.sample(key, id).await?;
        let archive = crate::blobs::archive(blobs.as_ref(), key, &sample).await?;
        {
            let mut db = history.pool.get().await?;
            sql_query("UPDATE query_history_streams SET retention_seconds=1 WHERE id=$1")
                .bind::<SqlUuid, _>(key.stream)
                .execute(&mut db)
                .await?;
            sql_query("UPDATE query_history_samples SET captured_at=now()-interval '2 seconds' WHERE id=$1")
                .bind::<BigInt, _>(id).execute(&mut db).await?;
        }
        assert!(matches!(
            history.sample(key, id).await,
            Err(AppError::NotFound)
        ));
        assert_eq!(blobs.objects.lock().await.len(), 2);
        history.prune().await?;
        let objects = blobs.objects.lock().await;
        assert_eq!(objects.len(), 1);
        assert!(objects.contains_key(&archive));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn archive_is_retryable_and_never_replaces_the_source() -> anyhow::Result<()> {
        let history = temporary_history(MIGRATIONS).await?;
        let (key, stream) = update_stream(&history, "day").await?;
        let rows = [json!({"state": "snapshot"})];
        let id = history
            .append(key, stream.revision, "1.0.0", &rows, None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Snapshot not written"))?;
        let sample = history.sample(key, id).await?;
        let store = MemoryBlobs::default();
        store.fail_put.store(true, Ordering::Relaxed);
        assert!(matches!(
            blobs::archive(&store, key, &sample).await,
            Err(AppError::BadGateway(_))
        ));
        assert_eq!(history.sample(key, id).await?.rows, json!(rows));

        store.fail_put.store(false, Ordering::Relaxed);
        let archived = blobs::archive(&store, key, &sample).await?;
        assert_eq!(
            archived,
            format!(
                "history/v1/{}/{}/archive/{id}.json",
                key.instance, key.stream
            )
        );
        let bytes = store
            .get_bytes(&archived)
            .await?
            .ok_or_else(|| anyhow::anyhow!("No archive copy"))?;
        let record: Value = serde_json::from_slice(&bytes)?;
        assert_eq!(record["id"], json!(id));
        assert_eq!(record["rows"], json!(rows));

        store.fail_put.store(true, Ordering::Relaxed);
        assert_eq!(blobs::archive(&store, key, &sample).await?, archived);
        store
            .objects
            .lock()
            .await
            .insert(archived.clone(), b"other".to_vec());
        assert!(matches!(
            blobs::archive(&store, key, &sample).await,
            Err(AppError::Conflict(_))
        ));
        assert_eq!(store.get_bytes(&archived).await?, Some(b"other".to_vec()));
        assert_eq!(history.sample(key, id).await?.rows, json!(rows));
        Ok(())
    }
}
