use std::env;
use std::time::Duration;

use anyhow::{Context, Result};
use pipeline_core::Settings;
use sink_postgres::PostgresSink;
use source_kafka::KafkaSource;
use tokio_util::sync::CancellationToken;

fn required(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("variable {name} manquante"))
}

fn number(name: &str, default: u64) -> Result<u64> {
    match env::var(name) {
        Ok(v) => match v.parse() {
            Ok(n) if n > 0 => Ok(n),
            _ => anyhow::bail!("{name} doit être un entier positif, reçu « {v} »"),
        },
        Err(_) => Ok(default),
    }
}

/// `KAFKA_PROP_SECURITY_PROTOCOL=ssl` devient `security.protocol=ssl`.
fn kafka_properties() -> Vec<(String, String)> {
    env::vars()
        .filter_map(|(k, v)| {
            let key = k.strip_prefix("KAFKA_PROP_")?;
            Some((key.to_lowercase().replace('_', "."), v))
        })
        .collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let defaults = Settings::default();
    let settings = Settings {
        max_records: number("BATCH_MAX_RECORDS", defaults.max_records as u64)? as usize,
        max_delay: Duration::from_millis(number(
            "BATCH_MAX_DELAY_MS",
            defaults.max_delay.as_millis() as u64,
        )?),
        ..defaults
    };

    let mut sink = PostgresSink::connect(&required("DATABASE_URL")?)
        .await
        .context("connexion PostgreSQL")?;
    let mut source = KafkaSource::new(
        &required("KAFKA_BROKERS")?,
        &required("KAFKA_GROUP")?,
        &required("KAFKA_TOPIC")?,
        &kafka_properties(),
    )
    .context("création du consommateur Kafka")?;

    let stop = CancellationToken::new();
    let signal = stop.clone();
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        tracing::info!("arrêt demandé");
        signal.cancel();
    });

    tracing::info!("ingestion démarrée");
    pipeline_core::run(&mut source, &mut sink, &settings, stop).await?;
    tracing::info!("arrêt terminé");
    Ok(())
}
