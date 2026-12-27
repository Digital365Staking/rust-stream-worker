# rust-stream-worker

Ingestion Apache Kafka vers PostgreSQL, par lots, livraison « au moins une fois ».

## Démarrer

    docker compose up -d kafka postgres
    docker compose --profile app up -d --build ingestd
    cargo run --release -p loadgen -- localhost:9092 events 100000
    docker compose exec postgres psql -U ingest -c 'select count(*) from events'

La compilation demande Rust, cmake et un compilateur C++.

## Configuration

| Variable | Rôle | Défaut |
| --- | --- | --- |
| KAFKA_BROKERS, KAFKA_TOPIC, KAFKA_GROUP | Source | obligatoires |
| DATABASE_URL | PostgreSQL (schéma : crates/sink-postgres/schema.sql) | obligatoire |
| BATCH_MAX_RECORDS | Taille maximale d'un lot | 500 |
| BATCH_MAX_DELAY_MS | Attente maximale avant écriture | 100 |
| KAFKA_PROP_* | Propriété librdkafka (KAFKA_PROP_SESSION_TIMEOUT_MS) | |
| RUST_LOG | Niveau de log | info |

## Tests

    cargo test
    TEST_DATABASE_URL=postgres://ingest:ingest@localhost/ingest cargo test -p sink-postgres -- --ignored
    TEST_DATABASE_URL=postgres://ingest:ingest@localhost/ingest cargo test -p ingestd -- --ignored

## Comportement et limites actuelles

- Les messages invalides vont dans la table `rejected_events` (le topic DLQ viendra ensuite).
- Base indisponible : 8 tentatives, puis arrêt sans acquitter. L'orchestrateur relance, les messages sont relus.
- Pendant ces tentatives, les partitions ne sont pas mises en pause. Une écriture très lente peut provoquer
  une éviction du groupe (max.poll.interval.ms).
- Pas encore de TLS ni SASL dans la compilation, ni de métriques ou de sondes de santé.
