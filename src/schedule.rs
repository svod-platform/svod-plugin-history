use diesel::{
    QueryResult, QueryableByName, sql_query,
    sql_types::{Array, BigInt, Integer, Jsonb, Nullable, Text, Uuid as SqlUuid},
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde::Serialize;
use serde_json::Value;
use svod_kernel::{error::ApiResult, storage::internal};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    api::Range,
    blobs,
    store::{HistoryStore, StreamKey},
};

#[derive(QueryableByName)]
pub(super) struct Due {
    #[diesel(sql_type=SqlUuid)]
    pub id: Uuid,
    #[diesel(sql_type=SqlUuid)]
    pub revision: Uuid,
    #[diesel(sql_type=SqlUuid)]
    pub instance: Uuid,
    #[diesel(sql_type=Text)]
    pub operation: String,
    #[diesel(sql_type=Text)]
    pub variant: String,
    #[diesel(sql_type=BigInt)]
    pub contract: i64,
    #[diesel(sql_type=Jsonb)]
    pub access_scope: Value,
    #[diesel(sql_type=Jsonb)]
    pub args: Value,
    #[diesel(sql_type=Integer)]
    attempts: i32,
    #[diesel(sql_type=SqlUuid)]
    claim_token: Uuid,
}

#[async_trait::async_trait]
impl svod_kernel::diagnostics::Probe for crate::store::HistoryStore {
    async fn check(&self, max_age: i64) -> anyhow::Result<Vec<svod_kernel::diagnostics::Check>> {
        use svod_kernel::diagnostics::{Check, Status};

        #[derive(QueryableByName)]
        struct Summary {
            #[diesel(sql_type = BigInt)]
            streams: i64,
            #[diesel(sql_type = BigInt)]
            empty: i64,
            #[diesel(sql_type = BigInt)]
            stale: i64,
            #[diesel(sql_type = BigInt)]
            missed: i64,
            #[diesel(sql_type = Nullable<BigInt>)]
            oldest: Option<i64>,
        }

        // Look up one indexed sample per stream. Never read or aggregate result payloads.
        let row = sql_query(
            "SELECT count(*) AS streams, count(*) FILTER (WHERE captured_at IS NULL) AS empty,
                count(*) FILTER (WHERE captured_at < now() - LEAST($1, 2::bigint * interval_seconds)
                    * interval '1 second') AS stale,
                (SELECT count(*) FROM query_history_intervals WHERE reason IS NOT NULL) AS missed,
                floor(extract(epoch FROM now() - min(captured_at)))::bigint AS oldest
             FROM query_history_streams s LEFT JOIN LATERAL (
                 SELECT captured_at FROM query_history_samples
                 WHERE stream = s.id ORDER BY captured_at DESC LIMIT 1
             ) last ON true WHERE mode <> 'off' AND access_scope IS NOT NULL",
        )
        .bind::<BigInt, _>(max_age)
        .get_result::<Summary>(&mut *self.pool.get().await?)
        .await?;
        let status = if row.stale > 0 {
            Status::Stale
        } else if row.empty > 0 {
            Status::NotLoaded
        } else {
            Status::Healthy
        };
        let mut check = Check::new("streams", status)
            .measure("active", row.streams)
            .measure("not_loaded", row.empty)
            .measure("stale", row.stale)
            .measure("missed_intervals", row.missed);
        if let Some(age) = row.oldest {
            check = check.measure("oldest_sample_seconds", age);
        }
        Ok(vec![check])
    }
}

pub(super) async fn take_due(
    db: &mut AsyncPgConnection,
    enabled: &[Uuid],
) -> QueryResult<Vec<Due>> {
    if enabled.is_empty() {
        return Ok(Vec::new());
    }
    let mut tasks = sql_query("WITH due AS MATERIALIZED (
        SELECT id,next_at,CASE WHEN attempts=0 THEN
            date_bin(make_interval(secs => interval_seconds),statement_timestamp(),next_at)
            ELSE next_at END AS scheduled
        FROM query_history_streams
        WHERE instance=ANY($1) AND mode='interval' AND access_scope IS NOT NULL
            AND next_at<=statement_timestamp()
            AND (retry_at IS NULL OR retry_at<=statement_timestamp())
        ORDER BY COALESCE(retry_at,next_at),id LIMIT 8 FOR UPDATE SKIP LOCKED
    ), gaps AS (
        INSERT INTO query_history_intervals(stream,starts_at,ends_at,reason)
        SELECT id,next_at,scheduled,'missed' FROM due WHERE next_at<scheduled
    )
    UPDATE query_history_streams s SET next_at=due.scheduled,
        attempts=least(s.attempts+1,3),claim_token=gen_random_uuid(),retry_at=CASE WHEN s.attempts=3 THEN NULL
            ELSE statement_timestamp()+interval '90 seconds' END
    FROM due WHERE s.id=due.id
    RETURNING s.id,s.revision,s.instance,s.operation,s.variant,s.contract,s.access_scope,s.args,s.claim_token,
        CASE WHEN s.retry_at IS NULL THEN 4 ELSE s.attempts END AS attempts")
        .bind::<Array<SqlUuid>, _>(enabled)
        .load::<Due>(db).await?;
    for expired in tasks.iter().filter(|task| task.attempts == 4) {
        finish(db, expired, Some("worker_lost")).await?;
    }
    tasks.retain(|task| task.attempts <= 3);
    Ok(tasks)
}

pub(super) async fn finish(
    db: &mut AsyncPgConnection,
    task: &Due,
    reason: Option<&str>,
) -> QueryResult<bool> {
    let count = sql_query(
        "WITH ended AS (
        UPDATE query_history_streams SET next_at=next_at+make_interval(secs => interval_seconds),
            attempts=0,retry_at=NULL,claim_token=NULL
        WHERE id=$1 AND revision=$2 AND claim_token=$3 AND mode='interval'
        RETURNING id,next_at-make_interval(secs => interval_seconds) AS starts_at,next_at
    )
    INSERT INTO query_history_intervals(stream,starts_at,ends_at,reason)
    SELECT id,starts_at,next_at,$4 FROM ended",
    )
    .bind::<SqlUuid, _>(task.id)
    .bind::<SqlUuid, _>(task.revision)
    .bind::<SqlUuid, _>(task.claim_token)
    .bind::<Nullable<Text>, _>(reason)
    .execute(db)
    .await?;
    Ok(count != 0)
}

pub(super) async fn failure(
    history: &HistoryStore,
    task: &Due,
    reason: &str,
    retryable: bool,
) -> ApiResult<()> {
    let mut db = history.pool.get().await.map_err(internal)?;
    if retryable && task.attempts < 3 {
        sql_query("UPDATE query_history_streams SET retry_at=statement_timestamp()+make_interval(secs => $4::integer)
            WHERE id=$1 AND revision=$2 AND claim_token=$3 AND mode='interval'")
            .bind::<SqlUuid, _>(task.id).bind::<SqlUuid, _>(task.revision)
            .bind::<SqlUuid, _>(task.claim_token).bind::<Integer, _>(if task.attempts == 1 { 5 } else { 15 })
            .execute(&mut db).await.map_err(internal)?;
    } else {
        finish(&mut db, task, Some(reason))
            .await
            .map_err(internal)?;
    }
    Ok(())
}

#[derive(Serialize, ToSchema, Default)]
pub(super) struct Completeness {
    /// Null means history has no expiry policy.
    #[schema(required = true)]
    retention_seconds: Option<i32>,
    /// Effective beginning of coverage for the current interval policy (Unix ms).
    #[schema(required = true)]
    tracked_from_ms: Option<i64>,
    /// Exclusive upper bound of checked coverage; older recorded gaps may still exist.
    #[schema(required = true)]
    checked_until_ms: Option<i64>,
    /// True only for a bounded request entirely inside checked interval coverage with no gaps.
    complete: bool,
    /// Newest 20 gaps overlapping the requested time range; independent of sample pagination.
    gaps: Vec<Gap>,
    more_gaps: bool,
}

#[derive(QueryableByName, Serialize, ToSchema)]
pub(super) struct Gap {
    #[diesel(sql_type=BigInt)]
    from_ms: i64,
    #[diesel(sql_type=BigInt)]
    until_ms: i64,
    #[diesel(sql_type=Text)]
    reason: String,
}

const RETENTION_CUTOFF: &str = "statement_timestamp()-make_interval(secs => s.retention_seconds)";

impl HistoryStore {
    pub(super) async fn completeness(
        &self,
        key: StreamKey,
        range: &Range,
    ) -> ApiResult<Completeness> {
        #[derive(QueryableByName)]
        struct Coverage {
            #[diesel(sql_type=Nullable<Integer>)]
            retention_seconds: Option<i32>,
            #[diesel(sql_type=Nullable<BigInt>)]
            tracked_from_ms: Option<i64>,
            #[diesel(sql_type=Nullable<BigInt>)]
            checked_until_ms: Option<i64>,
        }
        let mut db = self.pool.get().await.map_err(internal)?;
        let coverage = sql_query(format!("SELECT s.retention_seconds,CASE WHEN s.mode='interval' THEN
            ceil(extract(epoch FROM greatest(s.tracked_since,{RETENTION_CUTOFF}))*1000)::bigint END AS tracked_from_ms,
            CASE WHEN s.mode='interval' THEN
            floor(extract(epoch FROM least(s.next_at,statement_timestamp()))*1000)::bigint END AS checked_until_ms
            FROM query_history_streams s WHERE s.id=$1 AND s.instance=$2"))
            .bind::<SqlUuid, _>(key.stream).bind::<SqlUuid, _>(key.instance)
            .get_result::<Coverage>(&mut db).await.map_err(internal)?;
        let mut gaps = sql_query(format!("SELECT floor(extract(epoch FROM greatest(g.starts_at,{RETENTION_CUTOFF}))*1000)::bigint AS from_ms,
            ceil(extract(epoch FROM g.ends_at)*1000)::bigint AS until_ms,g.reason
            FROM query_history_intervals g JOIN query_history_streams s ON s.id=g.stream
            WHERE g.stream=$1 AND g.reason IS NOT NULL AND ({RETENTION_CUTOFF} IS NULL OR g.ends_at>{RETENTION_CUTOFF})
                AND ($2::bigint IS NULL OR g.ends_at>to_timestamp($2/1000.0))
                AND ($3::bigint IS NULL OR greatest(g.starts_at,{RETENTION_CUTOFF})<to_timestamp($3/1000.0))
            ORDER BY g.starts_at DESC LIMIT 21"))
            .bind::<SqlUuid, _>(key.stream).bind::<Nullable<BigInt>, _>(range.from_ms)
            .bind::<Nullable<BigInt>, _>(range.until_ms)
            .load::<Gap>(&mut db).await.map_err(internal)?;
        let more_gaps = gaps.len() > 20;
        if more_gaps {
            gaps.pop();
        }
        let complete = gaps.is_empty()
            && matches!((range.from_ms, range.until_ms, coverage.tracked_from_ms, coverage.checked_until_ms),
                (Some(from), Some(until), Some(tracked), Some(checked)) if from >= tracked && until <= checked);
        Ok(Completeness {
            retention_seconds: coverage.retention_seconds,
            tracked_from_ms: coverage.tracked_from_ms,
            checked_until_ms: coverage.checked_until_ms,
            complete,
            gaps,
            more_gaps,
        })
    }

    pub(super) async fn prune(&self) -> ApiResult<()> {
        #[derive(QueryableByName)]
        struct Expired {
            #[diesel(sql_type=SqlUuid)]
            stream: Uuid,
            #[diesel(sql_type=SqlUuid)]
            instance: Uuid,
            #[diesel(sql_type=SqlUuid)]
            payload: Uuid,
        }
        let mut db = self.pool.get().await.map_err(internal)?;
        sql_query(format!("WITH expired AS (
            SELECT r.id FROM query_history_samples r JOIN query_history_streams s ON s.id=r.stream
            WHERE s.retention_seconds IS NOT NULL AND r.captured_at<{RETENTION_CUTOFF}
            ORDER BY r.captured_at LIMIT 500
            FOR UPDATE OF r SKIP LOCKED
        ), removed AS (
            DELETE FROM query_history_samples r USING expired e WHERE r.id=e.id RETURNING r.stream,r.payload_blob
        )
        INSERT INTO query_history_expired_blobs(stream,payload)
        SELECT stream,payload_blob FROM removed WHERE payload_blob IS NOT NULL ON CONFLICT DO NOTHING"))
            .execute(&mut db).await.map_err(internal)?;
        sql_query(format!("WITH expired AS (
            SELECT g.stream,g.starts_at FROM query_history_intervals g JOIN query_history_streams s ON s.id=g.stream
            WHERE s.retention_seconds IS NOT NULL AND g.ends_at<={RETENTION_CUTOFF}
            ORDER BY g.ends_at LIMIT 500 FOR UPDATE OF g SKIP LOCKED
        )
        DELETE FROM query_history_intervals g USING expired e WHERE g.stream=e.stream AND g.starts_at=e.starts_at"))
            .execute(&mut db).await.map_err(internal)?;
        let Some(blob_store) = self.blob_storage() else {
            return Ok(());
        };
        let expired = sql_query("WITH due AS (
            SELECT stream,payload FROM query_history_expired_blobs WHERE retry_at<=statement_timestamp()
            ORDER BY retry_at LIMIT 64 FOR UPDATE SKIP LOCKED
        )
        UPDATE query_history_expired_blobs e SET retry_at=statement_timestamp()+interval '5 minutes'
        FROM due,query_history_streams s WHERE e.stream=due.stream AND e.payload=due.payload AND s.id=e.stream
        RETURNING e.stream,e.payload,s.instance")
            .load::<Expired>(&mut db).await.map_err(internal)?;
        drop(db);
        for item in expired {
            let key = StreamKey {
                instance: item.instance,
                stream: item.stream,
            };
            let object = blobs::payload_key(key, item.payload);
            let deleted = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                blob_store.delete(&object),
            )
            .await;
            if !matches!(deleted, Ok(Ok(_))) {
                tracing::warn!(%object, "History payload deletion will retry");
                continue;
            }
            sql_query("DELETE FROM query_history_expired_blobs WHERE stream=$1 AND payload=$2")
                .bind::<SqlUuid, _>(item.stream)
                .bind::<SqlUuid, _>(item.payload)
                .execute(&mut self.pool.get().await.map_err(internal)?)
                .await
                .map_err(internal)?;
        }
        Ok(())
    }
}
