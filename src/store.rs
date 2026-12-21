use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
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
use svod_plugin_host::{Connection, Query, Registry, Snapshot};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    api::{Policy, Range},
    blobs,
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

    pub(super) fn use_blob_storage(&self, blobs: Arc<dyn BlobStore>) -> anyhow::Result<()> {
        self.blobs
            .set(blobs)
            .map_err(|_| anyhow::anyhow!("Хранилище истории уже настроено"))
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

pub(super) fn access_scope<'a>(
    conn: &'a Connection,
    query: &'a Query,
    dependencies: Vec<(&'a Connection, &'a Query)>,
) -> ApiResult<Value> {
    let mut scopes = BTreeMap::<_, (_, BTreeSet<_>)>::new();
    for (connection, operation) in std::iter::once((conn, query)).chain(dependencies) {
        scopes
            .entry(connection.id.as_str())
            .or_insert_with(|| (connection.instance, BTreeSet::new()))
            .1
            .extend(operation.required_permissions.iter().map(String::as_str));
    }
    serde_json::to_value(scopes).map_err(internal)
}

pub(super) async fn configure(
    pool: &PgPool,
    instance: Uuid,
    query: &Query,
    scope: &Value,
    policy: Policy,
) -> ApiResult<()> {
    let mode = policy.mode.name();
    let count = sql_query("INSERT INTO query_history_streams(instance,operation,variant,contract,args,mode,interval_seconds,next_at,access_scope)
        VALUES ($1,$2,$3,$4,$5,$6,$7,now()+make_interval(secs => $7::integer),$8)
        ON CONFLICT (instance,operation,variant,contract,(md5(args::text)),(md5(access_scope::text)))
        WHERE access_scope IS NOT NULL DO UPDATE SET
        mode=excluded.mode, interval_seconds=excluded.interval_seconds, next_at=excluded.next_at,
        revision=gen_random_uuid() WHERE query_history_streams.args=excluded.args
            AND query_history_streams.access_scope=excluded.access_scope")
        .bind::<SqlUuid,_>(instance).bind::<Text,_>(&query.name).bind::<Text,_>(&query.variant)
        .bind::<BigInt,_>(i64::from(query.version)).bind::<Jsonb,_>(policy.args)
        .bind::<Text,_>(mode).bind::<Nullable<Integer>,_>(policy.interval_seconds)
        .bind::<Jsonb,_>(scope)
        .execute(&mut pool.get().await.map_err(internal)?).await.map_err(internal)?;
    if count == 0 {
        return Err(AppError::Conflict("Конфликт ключей истории".into()));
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
        snapshot: &Snapshot,
        conn: &Connection,
        query: &Query,
        args: &Value,
        rows: &[Value],
    ) -> ApiResult<()> {
        let scope = access_scope(conn, query, conn.history_dependencies(snapshot)?)?;
        if let Some(stream) = stream(&self.pool, conn.instance, query, &scope, args).await?
            && stream.mode == "update"
        {
            let key = StreamKey {
                instance: conn.instance,
                stream: stream.id,
            };
            self.append(key, stream.revision, &conn.version, rows, false)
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
        scheduled: bool,
    ) -> ApiResult<Option<i64>> {
        let rows = serde_json::to_string(rows).map_err(internal)?;
        let (payload, saved) = {
            let mut db = self.pool.get().await.map_err(internal)?;
            let payload = if let Some(store) = self.blobs.get() {
                if !Self::is_writable(&mut db, key, revision, &rows).await? {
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
            let saved = if scheduled {
                db.transaction(async |db| {
                    if Registry::lock_enabled_instances(db, &[key.instance])
                        .await?
                        .is_empty()
                    {
                        return Ok(None);
                    }
                    append_on(db, key, revision, version, &rows, blob).await
                })
                .await
            } else {
                append_on(&mut db, key, revision, version, &rows, blob).await
            }
            .map_err(internal)?;
            (payload, saved)
        };
        // При ошибке PostgreSQL результат записи может быть неизвестен. Удаляем
        // объект только если PostgreSQL подтвердил, что запись не состоялась.
        if saved.is_none()
            && let Some((store, _, object)) = payload
            && let Err(err) = store.delete(&object).await
        {
            tracing::warn!(%object, %err, "Не удалось удалить объект без записи истории");
        }
        Ok(saved)
    }

    async fn is_writable(
        db: &mut AsyncPgConnection,
        key: StreamKey,
        revision: Uuid,
        rows: &str,
    ) -> ApiResult<bool> {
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
            .get_result::<Writable>(db)
            .await.map_err(internal)?;
        Ok(result.writable)
    }
}

// UPDATE повторно проверяет ревизию и содержимое после блокировки строки.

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
    mode: String,
    package_version: String,
    #[schema(value_type = Vec<Object>)]
    rows: Value,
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
        JOIN query_history_streams s ON s.id=r.stream WHERE r.stream=$1 AND s.instance=$2";

impl HistoryStore {
    async fn hydrate(&self, key: StreamKey, sample: StoredSample) -> ApiResult<Sample> {
        let rows = if let Some(id) = sample.payload_blob {
            let store = self.blobs.get().ok_or_else(|| {
                AppError::NotConfigured("Хранилище снимков истории не подключено".into())
            })?;
            let object = blobs::payload_key(key, id);
            let bytes = store.get_bytes(&object).await?.ok_or_else(|| {
                AppError::BadGateway("Объект снимка истории не найден в хранилище".into())
            })?;
            let rows: Vec<Value> = serde_json::from_slice(&bytes).map_err(|_| {
                AppError::BadGateway("Хранилище вернуло повреждённый снимок истории".into())
            })?;
            Value::Array(rows)
        } else {
            sample
                .result
                .ok_or_else(|| AppError::Internal("В снимке истории нет данных".into()))?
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

#[derive(QueryableByName)]
struct Due {
    #[diesel(sql_type=SqlUuid)]
    id: Uuid,
    #[diesel(sql_type=SqlUuid)]
    revision: Uuid,
    #[diesel(sql_type=SqlUuid)]
    instance: Uuid,
    #[diesel(sql_type=Text)]
    operation: String,
    #[diesel(sql_type=Text)]
    variant: String,
    #[diesel(sql_type=BigInt)]
    contract: i64,
    #[diesel(sql_type=Jsonb)]
    access_scope: Value,
    #[diesel(sql_type=Jsonb)]
    args: Value,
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
            WHERE instance=ANY($1) AND mode='interval' AND access_scope IS NOT NULL AND next_at<=now()) AS due",
    )
    .bind::<Array<SqlUuid>, _>(&enabled)
    .get_result::<Check>(&mut db)
    .await
    .map_err(internal)?;
    Ok(check.due)
}

async fn take_due(db: &mut AsyncPgConnection, enabled: &[Uuid]) -> QueryResult<Vec<Due>> {
    if enabled.is_empty() {
        return Ok(Vec::new());
    }
    sql_query("WITH due AS (SELECT id FROM query_history_streams
            WHERE instance=ANY($1) AND mode='interval' AND access_scope IS NOT NULL AND next_at<=now()
            ORDER BY next_at LIMIT 8 FOR UPDATE SKIP LOCKED)
        UPDATE query_history_streams s SET next_at=now()+make_interval(secs => s.interval_seconds)
        FROM due WHERE s.id=due.id RETURNING s.id,s.revision,s.instance,s.operation,s.variant,s.contract,s.access_scope,s.args")
        .bind::<Array<SqlUuid>, _>(enabled)
        .load::<Due>(db)
        .await
}

pub(super) async fn poll_due(state: &AppState) -> ApiResult<()> {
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
        let Some(conn) = current
            .connections
            .values()
            .find(|c| c.instance == task.instance)
            .cloned()
        else {
            continue;
        };
        let history = history.clone();
        let state = state.clone();
        let current = current.clone();
        let registry = registry.clone();
        pending.spawn(async move {
            let Some(query) = conn.queries.iter().find(|q| {
                q.publish
                    && q.name == task.operation
                    && q.variant == task.variant
                    && i64::from(q.version) == task.contract
            }) else {
                return;
            };
            let result = async {
                let scope = access_scope(&conn, query, conn.history_dependencies(&current)?)?;
                if scope != task.access_scope {
                    return Ok(None);
                }
                let rows = conn.sample(&state, None, query, &task.args).await?;
                if !Arc::ptr_eq(&current, &registry.snapshot()) {
                    return Ok(None);
                }
                let key = StreamKey {
                    instance: task.instance,
                    stream: task.id,
                };
                history
                    .append(key, task.revision, &conn.version, &rows, true)
                    .await
            }
            .await;
            if let Err(err) = result {
                tracing::warn!(stream=%task.id,%err,"Не удалось записать снимок по расписанию");
            }
        });
    }
    while let Some(outcome) = pending.join_next().await {
        outcome.map_err(internal)?;
    }
    Ok(())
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
    use svod_kernel::blobs::BlobMeta;
    use tokio::sync::Mutex;

    async fn temporary_history() -> anyhow::Result<HistoryStore> {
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
            std::env::var("ASOC_TEST_DATABASE_URL")?,
            config,
        );
        let pool = PgPool::builder(manager).max_size(1).build()?;
        pool.get()
            .await?
            .batch_execute(
                &include_str!("../migrations/initial.sql")
                    .replace("CREATE TABLE", "CREATE TEMP TABLE"),
            )
            .await?;
        Ok(HistoryStore::new(pool))
    }

    async fn migrate_payloads(history: &HistoryStore) -> anyhow::Result<()> {
        history
            .pool
            .get()
            .await?
            .batch_execute(include_str!("../migrations/blob_payloads.sql"))
            .await?;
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
    #[ignore = "requires ASOC_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn claims_only_enabled_streams_in_bounded_batches() -> anyhow::Result<()> {
        let mut db =
            AsyncPgConnection::establish(&std::env::var("ASOC_TEST_DATABASE_URL")?).await?;
        db.batch_execute("SET search_path = pg_temp").await?;
        db.batch_execute(
            &include_str!("../migrations/initial.sql").replace("CREATE TABLE", "CREATE TEMP TABLE"),
        )
        .await?;
        db.batch_execute(include_str!("../migrations/access_scopes.sql"))
            .await?;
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
    #[ignore = "requires ASOC_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn history_is_scoped_to_the_effective_access_contract() -> anyhow::Result<()> {
        use crate::api::Mode;

        let history = temporary_history().await?;
        migrate_payloads(&history).await?;
        let (legacy_key, legacy) = update_stream(&history, "day").await?;
        let legacy_id = history
            .append(legacy_key, legacy.revision, "1.0.0", &[], false)
            .await?
            .ok_or(AppError::NotFound)?;
        history
            .pool
            .get()
            .await?
            .batch_execute(include_str!("../migrations/access_scopes.sql"))
            .await?;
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
            .append(key, old.revision, "1.0.0", &[], false)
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
    #[ignore = "requires ASOC_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn deduplicates_updates_but_keeps_explicit_samples_and_fences_old_polls()
    -> anyhow::Result<()> {
        let history = temporary_history().await?;
        migrate_payloads(&history).await?;
        let (key, stream) = update_stream(&history, "day").await?;
        let rows = [json!({"state":"running"})];
        assert!(
            history
                .append(key, stream.revision, "1.0.0", &rows, false)
                .await?
                .is_some()
        );
        assert_eq!(
            history
                .append(key, stream.revision, "1.0.0", &rows, false)
                .await?,
            None
        );
        assert!(
            history
                .append(key, stream.revision, "1.0.0", &[], false)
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
                .append(key, stream.revision, "1.0.0", &rows, false)
                .await?,
            None
        );
        for _ in 0..2 {
            assert!(
                history
                    .append(key, next.revision, "1.0.0", &[], false)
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
                return Err(AppError::BadGateway("Не удалось записать объект".into()));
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
    #[ignore = "requires ASOC_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn blob_payloads_keep_legacy_rows_and_scope_reads_after_storage_failures()
    -> anyhow::Result<()> {
        let history = temporary_history().await?;
        let (key, stream) = update_stream(&history, "day").await?;
        sql_query(
            "INSERT INTO pg_temp.query_history_samples(stream,mode,package_version,result)
            VALUES($1,'snapshot','1.0.0','[{\"legacy\":true}]')",
        )
        .bind::<SqlUuid, _>(key.stream)
        .execute(&mut history.pool.get().await?)
        .await?;
        migrate_payloads(&history).await?;
        let store = Arc::new(MemoryBlobs::default());
        history.use_blob_storage(store.clone())?;

        let rows = [json!({"state": "new"})];
        store.fail_put.store(true, Ordering::Relaxed);
        assert!(matches!(
            history
                .append(key, stream.revision, "1.1.0", &rows, false)
                .await,
            Err(AppError::BadGateway(_))
        ));
        assert_eq!(history.samples(key, &all_samples(), 10).await?.0.len(), 1);
        store.fail_put.store(false, Ordering::Relaxed);
        let id = history
            .append(key, stream.revision, "1.1.0", &rows, false)
            .await?
            .ok_or_else(|| anyhow::anyhow!("После исправления хранилища снимок не записан"))?;

        store.fail_put.store(true, Ordering::Relaxed);
        assert_eq!(
            history
                .append(key, stream.revision, "1.1.0", &rows, false)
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
            .ok_or_else(|| anyhow::anyhow!("Нет ссылки на объект"))?;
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
            .append(key, stream.revision, "1.2.0", &[], false)
            .await?;
        let (page, next) = history.samples(key, &all_samples(), 1).await?;
        assert_eq!(next, new_inline);
        assert_eq!(page[0].rows, json!([]));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ASOC_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn archive_is_retryable_and_never_replaces_the_source() -> anyhow::Result<()> {
        let history = temporary_history().await?;
        migrate_payloads(&history).await?;
        let (key, stream) = update_stream(&history, "day").await?;
        let rows = [json!({"state": "snapshot"})];
        let id = history
            .append(key, stream.revision, "1.0.0", &rows, false)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Снимок не записан"))?;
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
            .ok_or_else(|| anyhow::anyhow!("Нет архивной копии"))?;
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
