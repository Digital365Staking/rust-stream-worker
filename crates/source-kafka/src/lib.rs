//! Source Kafka : les offsets ne sont enregistrés que sur appel de `ack`.

use std::collections::HashMap;

use pipeline_core::{BoxError, Record, Source};
use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

pub struct KafkaSource {
    consumer: StreamConsumer,
}

impl KafkaSource {
    /// `extra` accepte toute propriété librdkafka (TLS, SASL, préchargement...).
    pub fn new(
        brokers: &str,
        group: &str,
        topic: &str,
        extra: &[(String, String)],
    ) -> Result<Self, KafkaError> {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", brokers)
            .set("group.id", group)
            .set("auto.offset.reset", "earliest");
        for (key, value) in extra {
            config.set(key, value);
        }
        // Appliqués en dernier : la garantie de livraison en dépend.
        config
            .set("enable.auto.commit", "true")
            .set("enable.auto.offset.store", "false");

        let consumer: StreamConsumer = config.create()?;
        consumer.subscribe(&[topic])?;
        Ok(Self { consumer })
    }
}

impl Source for KafkaSource {
    async fn recv(&mut self) -> Result<Record, BoxError> {
        let message = self.consumer.recv().await?;
        Ok(Record {
            topic: message.topic().to_owned(),
            partition: message.partition(),
            offset: message.offset(),
            payload: message.payload().map(<[u8]>::to_vec),
        })
    }

    fn ack(&mut self, records: &[Record]) -> Result<(), BoxError> {
        // Seul le plus grand offset de chaque partition compte.
        let mut last: HashMap<(&str, i32), i64> = HashMap::new();
        for r in records {
            let offset = last.entry((&r.topic, r.partition)).or_insert(r.offset);
            *offset = (*offset).max(r.offset);
        }
        let mut failure = None;
        for ((topic, partition), offset) in last {
            // Une partition retirée ne doit pas bloquer les autres.
            if let Err(e) = self.consumer.store_offset(topic, partition, offset) {
                failure = Some(e);
            }
        }
        failure.map_or(Ok(()), |e| Err(e.into()))
    }

    fn close(&mut self) -> Result<(), BoxError> {
        match self.consumer.commit_consumer_state(CommitMode::Sync) {
            Ok(()) | Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}
