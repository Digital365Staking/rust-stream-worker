//! Générateur de charge : `loadgen <brokers> <topic> <nombre> [octets]`

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 3 {
        bail!("usage : loadgen <brokers> <topic> <nombre> [octets]");
    }
    let total: u64 = args[2].parse().context("nombre de messages")?;
    let size: usize = match args.get(3) {
        Some(s) => s.parse().context("taille")?,
        None => 512,
    };

    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", &args[0])
        .set("acks", "all")
        .set("linger.ms", "20")
        .create()?;

    let padding = "x".repeat(size.saturating_sub(32));
    let start = Instant::now();
    for id in 0..total {
        let payload = format!("{{\"id\":{id},\"data\":\"{padding}\"}}");
        let key = id.to_string();
        let mut record = BaseRecord::to(&args[1]).key(&key).payload(&payload);
        loop {
            match producer.send(record) {
                Ok(()) => break,
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                    producer.poll(Duration::from_millis(50));
                    record = back;
                }
                Err((e, _)) => return Err(e.into()),
            }
        }
        producer.poll(Duration::ZERO);
    }
    producer.flush(Duration::from_secs(60))?;
    println!(
        "{total} messages envoyés en {:.1} s",
        start.elapsed().as_secs_f64()
    );
    Ok(())
}
