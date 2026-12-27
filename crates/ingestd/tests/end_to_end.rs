//! Kafka simulé par librdkafka et vraie base PostgreSQL.
//! `TEST_DATABASE_URL=... cargo test -p ingestd -- --ignored`

use std::time::Duration;

use pipeline_core::{Record, Settings, Sink, SinkError, run};
use rdkafka::config::ClientConfig;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{FutureProducer, FutureRecord};
use sink_postgres::{PostgresSink, SCHEMA};
use source_kafka::KafkaSource;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

/// Écrit en base puis signale un échec : simule un crash avant l'acquittement.
struct CrashAfterWrite(PostgresSink);

impl Sink for CrashAfterWrite {
    async fn write(&mut self, batch: &[Record]) -> Result<(), SinkError> {
        self.0.write(batch).await?;
        Err(SinkError::Permanent("crash simulé".into()))
    }
}

async fn count(pool: &PgPool, sql: &'static str, topic: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(topic)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn replay_after_crash_loses_and_duplicates_nothing() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let pool = PgPool::connect(&url).await.unwrap();
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();

    let topic = format!("e2e-{}", std::process::id());
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic(&topic, 3, 1).unwrap();
    let brokers = cluster.bootstrap_servers();

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    for i in 0..1000 {
        let payload = if i % 100 == 0 {
            "invalide".into()
        } else {
            format!("{{\"id\":{i}}}")
        };
        producer
            .send(
                FutureRecord::<(), _>::to(&topic)
                    .partition(i % 3)
                    .payload(&payload),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }

    let settings = Settings::default();
    let extra = [("session.timeout.ms".to_owned(), "6000".to_owned())];
    let connect = || KafkaSource::new(&brokers, "e2e", &topic, &extra).unwrap();

    // 1er passage : le premier lot est écrit mais jamais acquitté.
    {
        let mut source = connect();
        let mut sink = CrashAfterWrite(PostgresSink::connect(&url).await.unwrap());
        let result = run(&mut source, &mut sink, &settings, CancellationToken::new()).await;
        assert!(result.is_err());
    }

    // 2e passage : tout est relu depuis le dernier offset validé.
    let mut source = connect();
    let mut sink = PostgresSink::connect(&url).await.unwrap();
    let stop = CancellationToken::new();
    let watcher = stop.clone();
    let total = "SELECT (SELECT count(*) FROM events WHERE topic = $1) \
                 + (SELECT count(*) FROM rejected_events WHERE topic = $1)";
    let (result, ()) = tokio::join!(run(&mut source, &mut sink, &settings, stop), async {
        for _ in 0..300 {
            if count(&pool, total, &topic).await >= 1000 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        watcher.cancel();
    });
    result.unwrap();

    let events = "SELECT count(*) FROM events WHERE topic = $1";
    let rejected = "SELECT count(*) FROM rejected_events WHERE topic = $1";
    assert_eq!(count(&pool, events, &topic).await, 990);
    assert_eq!(count(&pool, rejected, &topic).await, 10);
}
