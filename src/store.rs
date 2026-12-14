use diesel::{
    QueryableByName, sql_query,
    sql_types::{BigInt, Integer, Jsonb, Nullable, Text, Uuid as SqlUuid},
};
use diesel_async::RunQueryDsl;
use serde::Serialize;
use serde_json::Value;
use svod_kernel::{
    AppState,
    error::{ApiResult, AppError},
    storage::{PgPool, Storage, internal},
};
use svod_plugin_host::{Connection, Query, Registry};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::api::{Policy, Range};

pub(super) fn pool(state: &AppState) -> ApiResult<PgPool> {
    state
        .require::<Storage>()
        .pool()
        .cloned()
        .ok_or_else(|| AppError::NotConfigured("История требует PostgreSQL".into()))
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
    conn: &Connection,
    query: &Query,
    policy: Policy,
) -> ApiResult<()> {
    let mode = policy.mode.name();
    let count = sql_query("INSERT INTO query_history_streams(instance,operation,variant,contract,args,mode,interval_seconds,next_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,now()+make_interval(secs => $7::integer))
        ON CONFLICT (instance,operation,variant,contract,(md5(args::text))) DO UPDATE SET
        mode=excluded.mode, interval_seconds=excluded.interval_seconds, next_at=excluded.next_at,
        revision=gen_random_uuid() WHERE query_history_streams.args=excluded.args")
        .bind::<SqlUuid,_>(conn.instance).bind::<Text,_>(&query.name).bind::<Text,_>(&query.variant)
        .bind::<BigInt,_>(i64::from(query.version)).bind::<Jsonb,_>(policy.args)
        .bind::<Text,_>(mode).bind::<Nullable<Integer>,_>(policy.interval_seconds)
        .execute(&mut pool.get().await.map_err(internal)?).await.map_err(internal)?;
    if count == 0 {
        return Err(AppError::Conflict("Конфликт ключей истории".into()));
    }
    Ok(())
}

pub(super) async fn stream(
    pool: &PgPool,
    conn: &Connection,
    query: &Query,
    args: &Value,
) -> ApiResult<Option<Stream>> {
    let mut found = sql_query("SELECT id, revision, mode, interval_seconds FROM query_history_streams
        WHERE instance=$1 AND operation=$2 AND variant=$3 AND contract=$4 AND md5(args::text)=md5($5::jsonb::text) AND args=$5")
        .bind::<SqlUuid,_>(conn.instance).bind::<Text,_>(&query.name).bind::<Text,_>(&query.variant)
        .bind::<BigInt,_>(i64::from(query.version)).bind::<Jsonb,_>(args)
        .load::<Stream>(&mut pool.get().await.map_err(internal)?).await.map_err(internal)?;
    Ok(found.pop())
}

pub(super) async fn observe(
    pool: &PgPool,
    conn: &Connection,
    query: &Query,
    args: &Value,
    rows: &[Value],
) -> ApiResult<()> {
    if let Some(stream) = stream(pool, conn, query, args).await?
        && stream.mode == "update"
    {
        append(pool, stream.id, stream.revision, &conn.version, rows).await?;
    }
    Ok(())
}

// A revision fence rejects late polls after a mode change. Concurrent identical updates
// contend on one stream row; PostgreSQL rechecks the fingerprint after the lock.
pub(super) async fn append(
    pool: &PgPool,
    id: Uuid,
    revision: Uuid,
    version: &str,
    rows: &[Value],
) -> ApiResult<Option<i64>> {
    #[derive(QueryableByName)]
    struct Saved {
        #[diesel(sql_type=BigInt)]
        id: i64,
    }
    let mut saved = sql_query("WITH data AS (SELECT $4::jsonb AS result, sha256(convert_to($4::jsonb::text,'UTF8')) AS hash),
        changed AS (UPDATE query_history_streams s SET last_hash=data.hash FROM data
            WHERE s.id=$1 AND s.revision=$2 AND s.mode <> 'off' AND (s.mode <> 'update' OR s.last_hash IS DISTINCT FROM data.hash)
            RETURNING s.id,s.mode)
        INSERT INTO query_history_samples(stream,mode,package_version,result)
        SELECT changed.id,changed.mode,$3,data.result FROM changed CROSS JOIN data RETURNING id")
        .bind::<SqlUuid,_>(id).bind::<SqlUuid,_>(revision).bind::<Text,_>(version)
        .bind::<Text,_>(serde_json::to_string(rows).map_err(internal)?)
        .load::<Saved>(&mut pool.get().await.map_err(internal)?).await.map_err(internal)?;
    Ok(saved.pop().map(|r| r.id))
}

#[derive(Serialize, ToSchema, QueryableByName)]
pub(super) struct Sample {
    #[diesel(sql_type=BigInt)]
    pub id: i64,
    #[diesel(sql_type=BigInt)]
    captured_ms: i64,
    #[diesel(sql_type=Text)]
    mode: String,
    #[diesel(sql_type=Text)]
    package_version: String,
    #[diesel(sql_type=Jsonb)]
    #[schema(value_type = Vec<Object>)]
    rows: Value,
}

pub(super) async fn samples(
    pool: &PgPool,
    id: Uuid,
    range: &Range,
    limit: i32,
) -> ApiResult<Vec<Sample>> {
    sql_query(
        "SELECT id,floor(extract(epoch from captured_at)*1000)::bigint AS captured_ms,
        mode,package_version,result AS rows FROM query_history_samples WHERE stream=$1
        AND ($2::bigint IS NULL OR captured_at >= to_timestamp($2/1000.0))
        AND ($3::bigint IS NULL OR captured_at < to_timestamp($3/1000.0))
        AND ($4::bigint IS NULL OR id < $4) ORDER BY id DESC LIMIT $5",
    )
    .bind::<SqlUuid, _>(id)
    .bind::<Nullable<BigInt>, _>(range.from_ms)
    .bind::<Nullable<BigInt>, _>(range.until_ms)
    .bind::<Nullable<BigInt>, _>(range.before)
    .bind::<Integer, _>(limit)
    .load::<Sample>(&mut pool.get().await.map_err(internal)?)
    .await
    .map_err(internal)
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
    connection: String,
    #[diesel(sql_type=Text)]
    operation: String,
    #[diesel(sql_type=Text)]
    variant: String,
    #[diesel(sql_type=BigInt)]
    contract: i64,
    #[diesel(sql_type=Jsonb)]
    args: Value,
}

pub(super) async fn has_due(state: &AppState) -> ApiResult<bool> {
    #[derive(QueryableByName)]
    struct Check {
        #[diesel(sql_type=diesel::sql_types::Bool)]
        due: bool,
    }
    let check = sql_query(
        "SELECT EXISTS (SELECT 1 FROM query_history_streams s
            JOIN plugin_host_connections c ON c.instance=s.instance AND c.enabled
            WHERE s.mode='interval' AND s.next_at<=now()) AS due",
    )
    .get_result::<Check>(&mut pool(state)?.get().await.map_err(internal)?)
    .await
    .map_err(internal)?;
    Ok(check.due)
}

pub(super) async fn poll_due(state: &AppState) -> ApiResult<()> {
    let pool = pool(state)?;
    let tasks = sql_query("WITH due AS (SELECT s.id,c.id AS connection FROM query_history_streams s
            JOIN plugin_host_connections c ON c.instance=s.instance AND c.enabled
            WHERE s.mode='interval' AND s.next_at<=now() ORDER BY s.next_at LIMIT 8 FOR UPDATE OF s SKIP LOCKED)
        UPDATE query_history_streams s SET next_at=now()+make_interval(secs => s.interval_seconds)
        FROM due WHERE s.id=due.id RETURNING s.id,s.revision,s.instance,due.connection,s.operation,s.variant,s.contract,s.args")
        .load::<Due>(&mut pool.get().await.map_err(internal)?).await.map_err(internal)?;
    if tasks.is_empty() {
        return Ok(());
    }
    let registry = state.require::<Registry>();
    let mut pending = tokio::task::JoinSet::new();
    for task in tasks {
        let pool = pool.clone();
        let Some(conn) = registry
            .snapshot()
            .connections
            .get(&task.connection)
            .filter(|c| c.instance == task.instance)
            .cloned()
        else {
            continue;
        };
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
                let rows = conn.sample(query, &task.args).await?;
                append(&pool, task.id, task.revision, &conn.version, &rows).await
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
    use diesel_async::{
        AsyncPgConnection, SimpleAsyncConnection, pooled_connection::AsyncDieselConnectionManager,
    };
    use serde_json::json;

    #[tokio::test]
    #[ignore = "requires ASOC_TEST_DATABASE_URL (session-local temporary tables)"]
    async fn deduplicates_updates_but_keeps_explicit_samples_and_fences_old_polls()
    -> anyhow::Result<()> {
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(std::env::var(
            "ASOC_TEST_DATABASE_URL",
        )?);
        let pool = PgPool::builder(manager).max_size(1).build()?;
        let mut db = pool.get().await?;
        db.batch_execute(
            &include_str!("../migrations/initial.sql").replace("CREATE TABLE", "CREATE TEMP TABLE"),
        )
        .await?;
        let stream=sql_query("INSERT INTO query_history_streams(instance,operation,variant,contract,args,mode)
            VALUES(gen_random_uuid(),'stats','day',1,'{}','update') RETURNING id,revision,mode,interval_seconds")
            .get_result::<Stream>(&mut db).await?;
        drop(db);
        let rows = [json!({"state":"running"})];
        assert!(
            append(&pool, stream.id, stream.revision, "1.0.0", &rows)
                .await?
                .is_some()
        );
        assert_eq!(
            append(&pool, stream.id, stream.revision, "1.0.0", &rows).await?,
            None
        );
        assert!(
            append(&pool, stream.id, stream.revision, "1.0.0", &[])
                .await?
                .is_some()
        );
        let next = sql_query(
            "UPDATE pg_temp.query_history_streams SET mode='snapshot',revision=gen_random_uuid()
            RETURNING id,revision,mode,interval_seconds",
        )
        .get_result::<Stream>(&mut pool.get().await?)
        .await?;
        assert_eq!(
            append(&pool, stream.id, stream.revision, "1.0.0", &rows).await?,
            None
        );
        for _ in 0..2 {
            assert!(
                append(&pool, stream.id, next.revision, "1.0.0", &[])
                    .await?
                    .is_some()
            );
        }
        let mut page = Range {
            args: json!({}),
            before: None,
            from_ms: None,
            until_ms: None,
            limit: None,
        };
        let all = samples(&pool, stream.id, &page, 10).await?;
        assert_eq!(all.len(), 4);
        assert_eq!(all[0].mode, "snapshot");
        assert_eq!(all[1].mode, "snapshot");
        assert_eq!(all[2].rows, json!([]));
        assert_eq!(all[3].rows, json!(rows));
        page.before = Some(all[2].id);
        assert_eq!(samples(&pool, stream.id, &page, 1).await?[0].id, all[3].id);
        page.until_ms = Some(all[3].captured_ms);
        assert!(samples(&pool, stream.id, &page, 1).await?.is_empty());
        Ok(())
    }
}
