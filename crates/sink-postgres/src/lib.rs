//! Sink PostgreSQL idempotent. Les messages invalides vont dans `rejected_events`,
//! dans la même transaction que les messages valides.

use pipeline_core::{Record, Sink, SinkError};
use serde_json::Value;
use sqlx::postgres::{PgPool, PgPoolOptions};

pub const SCHEMA: &str = include_str!("../schema.sql");

pub struct PostgresSink {
    pool: PgPool,
}

impl PostgresSink {
    pub async fn connect(url: &str) -> Result<Self, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect(url)
            .await?;
        Ok(Self { pool })
    }

    async fn insert(&self, rows: &Rows<'_>) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        if !rows.valid.offsets.is_empty() {
            sqlx::query(
                "INSERT INTO events (topic, kafka_partition, kafka_offset, payload) \
                 SELECT t, p, o, j::jsonb \
                 FROM UNNEST($1::text[], $2::int4[], $3::int8[], $4::text[]) AS x(t, p, o, j) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(&rows.valid.topics)
            .bind(&rows.valid.partitions)
            .bind(&rows.valid.offsets)
            .bind(&rows.json)
            .execute(&mut *tx)
            .await?;
        }
        if !rows.rejected.offsets.is_empty() {
            sqlx::query(
                "INSERT INTO rejected_events (topic, kafka_partition, kafka_offset, payload, reason) \
                 SELECT * FROM UNNEST($1::text[], $2::int4[], $3::int8[], $4::bytea[], $5::text[]) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(&rows.rejected.topics)
            .bind(&rows.rejected.partitions)
            .bind(&rows.rejected.offsets)
            .bind(&rows.raw)
            .bind(&rows.reasons)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await
    }
}

impl Sink for PostgresSink {
    async fn write(&mut self, batch: &[Record]) -> Result<(), SinkError> {
        self.insert(&Rows::from_batch(batch))
            .await
            .map_err(classify)
    }
}

#[derive(Default)]
struct Keys<'a> {
    topics: Vec<&'a str>,
    partitions: Vec<i32>,
    offsets: Vec<i64>,
}

impl<'a> Keys<'a> {
    fn push(&mut self, r: &'a Record) {
        self.topics.push(&r.topic);
        self.partitions.push(r.partition);
        self.offsets.push(r.offset);
    }
}

#[derive(Default)]
struct Rows<'a> {
    valid: Keys<'a>,
    json: Vec<&'a str>,
    rejected: Keys<'a>,
    raw: Vec<Option<&'a [u8]>>,
    reasons: Vec<String>,
}

impl<'a> Rows<'a> {
    fn from_batch(batch: &'a [Record]) -> Self {
        let mut rows = Self::default();
        for record in batch {
            match validate(record.payload.as_deref()) {
                Ok(json) => {
                    rows.valid.push(record);
                    rows.json.push(json);
                }
                Err(reason) => {
                    rows.rejected.push(record);
                    rows.raw.push(record.payload.as_deref());
                    rows.reasons.push(reason);
                }
            }
        }
        rows
    }
}

fn validate(payload: Option<&[u8]>) -> Result<&str, String> {
    let bytes = payload.ok_or("message vide (tombstone)")?;
    let text = std::str::from_utf8(bytes).map_err(|e| format!("UTF-8 invalide : {e}"))?;
    let value: Value = serde_json::from_str(text).map_err(|e| format!("JSON invalide : {e}"))?;
    if contains_nul(&value) {
        return Err("caractère \\u0000 refusé par jsonb".into());
    }
    Ok(text)
}

fn contains_nul(value: &Value) -> bool {
    match value {
        Value::String(s) => s.contains('\0'),
        Value::Array(a) => a.iter().any(contains_nul),
        Value::Object(o) => o.iter().any(|(k, v)| k.contains('\0') || contains_nul(v)),
        _ => false,
    }
}

fn classify(error: sqlx::Error) -> SinkError {
    let transient = match &error {
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => true,
        // Classes SQLSTATE : connexion, rollback (deadlock), ressources, intervention.
        sqlx::Error::Database(db) => db
            .code()
            .is_some_and(|c| ["08", "40", "53", "57"].iter().any(|p| c.starts_with(p))),
        _ => false,
    };
    if transient {
        SinkError::Transient(error.into())
    } else {
        SinkError::Permanent(error.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_what_postgres_cannot_store() {
        assert!(validate(Some(br#"{"a":1}"#)).is_ok());
        assert!(validate(None).is_err());
        assert!(validate(Some(b"pas du json")).is_err());
        assert!(validate(Some(&[0xff])).is_err());
        assert!(validate(Some(br#"{"a":["\u0000"]}"#)).is_err());
    }

    /// Nécessite une base : `TEST_DATABASE_URL=... cargo test -- --ignored`
    #[tokio::test]
    #[ignore]
    async fn replay_creates_no_duplicate() {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
        let mut sink = PostgresSink::connect(&url).await.unwrap();
        sqlx::raw_sql(SCHEMA).execute(&sink.pool).await.unwrap();
        let topic = format!("test-{}", std::process::id());
        let record = |offset, payload: &[u8]| Record {
            topic: topic.clone(),
            partition: 0,
            offset,
            payload: Some(payload.to_vec()),
        };
        let batch = [record(0, b"{}"), record(1, b"oups"), record(2, b"[1]")];

        sink.write(&batch).await.unwrap();
        sink.write(&batch).await.unwrap();

        for (table, expected) in [("events", 2i64), ("rejected_events", 1)] {
            let sql = format!("SELECT count(*) FROM {table} WHERE topic = $1");
            let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(&topic)
                .fetch_one(&sink.pool)
                .await
                .unwrap();
            assert_eq!(count, expected, "{table}");
        }
    }
}
