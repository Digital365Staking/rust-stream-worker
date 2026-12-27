//! Cœur du pipeline : lots, retries, acquittement après écriture, arrêt propre.
//!
//! Garantie : au moins une fois. Un enregistrement n'est acquitté auprès de la
//! source qu'après confirmation du sink.

use std::time::Duration;

use tokio::time::{Instant, sleep, timeout_at};
use tokio_util::sync::CancellationToken;

/// Un message lu depuis la source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// `None` pour un tombstone Kafka.
    pub payload: Option<Vec<u8>>,
}

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    /// Base indisponible, deadlock... : on réessaie.
    #[error("erreur temporaire du sink : {0}")]
    Transient(#[source] BoxError),
    /// Schéma ou droits incorrects... : réessayer ne sert à rien.
    #[error("erreur définitive du sink : {0}")]
    Permanent(#[source] BoxError),
}

#[allow(async_fn_in_trait)]
pub trait Source {
    /// Doit être « cancel safe » : annuler le futur ne perd aucun message.
    async fn recv(&mut self) -> Result<Record, BoxError>;
    /// Marque des enregistrements comme traités.
    fn ack(&mut self, records: &[Record]) -> Result<(), BoxError>;
    /// Valide les acquittements restants avant la sortie.
    fn close(&mut self) -> Result<(), BoxError> {
        Ok(())
    }
}

#[allow(async_fn_in_trait)]
pub trait Sink {
    /// Écrit tout le lot ou rien. Doit être idempotent.
    async fn write(&mut self, batch: &[Record]) -> Result<(), SinkError>;
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub max_records: usize,
    pub max_bytes: usize,
    pub max_delay: Duration,
    /// Tentatives d'écriture ou de lecture avant d'abandonner.
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_records: 500,
            max_bytes: 8 * 1024 * 1024,
            max_delay: Duration::from_millis(100),
            max_attempts: 8,
            initial_backoff: Duration::from_millis(200),
            // Le total des attentes reste sous les 5 min de max.poll.interval.ms.
            max_backoff: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PipelineError {
    #[error("lecture impossible : {0}")]
    Source(#[source] BoxError),
    #[error("écriture abandonnée : {0}")]
    Sink(#[source] SinkError),
}

/// Tourne jusqu'à annulation de `stop` ou erreur définitive.
///
/// En cas d'erreur, rien du lot en cours n'est acquitté : il sera relu.
pub async fn run<S: Source, K: Sink>(
    source: &mut S,
    sink: &mut K,
    settings: &Settings,
    stop: CancellationToken,
) -> Result<(), PipelineError> {
    let mut batch: Vec<Record> = Vec::with_capacity(settings.max_records);
    let mut bytes = 0usize;
    let mut deadline = Instant::now();
    let mut read_failures = 0u32;
    let mut last_failure = Instant::now();

    loop {
        let full = batch.len() >= settings.max_records || bytes >= settings.max_bytes;
        let expired = !batch.is_empty() && Instant::now() >= deadline;

        if full || expired || (stop.is_cancelled() && !batch.is_empty()) {
            if !write_with_retry(sink, &batch, settings, &stop).await? {
                break; // arrêt demandé pendant que le sink était en panne
            }
            // Un échec d'acquittement (rebalance) provoque une relecture, pas une perte.
            if let Err(e) = source.ack(&batch) {
                tracing::warn!(error = %e, "acquittement refusé, le lot pourra être relu");
            }
            batch.clear();
            bytes = 0;
            continue;
        }
        if stop.is_cancelled() {
            break;
        }

        let next = tokio::select! {
            _ = stop.cancelled() => continue,
            next = async {
                if batch.is_empty() {
                    Some(source.recv().await)
                } else {
                    timeout_at(deadline, source.recv()).await.ok()
                }
            } => next,
        };

        match next {
            Some(Ok(record)) => {
                read_failures = 0;
                if batch.is_empty() {
                    deadline = Instant::now() + settings.max_delay;
                }
                bytes += record.payload.as_ref().map_or(0, Vec::len);
                batch.push(record);
            }
            Some(Err(e)) => {
                // Des erreurs espacées sur un topic calme ne doivent pas s'additionner.
                if last_failure.elapsed() > Duration::from_secs(60) {
                    read_failures = 0;
                }
                last_failure = Instant::now();
                read_failures += 1;
                if read_failures >= settings.max_attempts {
                    return Err(PipelineError::Source(e));
                }
                tracing::warn!(error = %e, attempt = read_failures, "erreur de lecture");
                tokio::select! {
                    _ = stop.cancelled() => {}
                    _ = sleep(backoff(settings, read_failures)) => {}
                }
            }
            None => {} // délai du lot écoulé, écrit au tour suivant
        }
    }

    if let Err(e) = source.close() {
        tracing::warn!(error = %e, "fermeture de la source incomplète");
    }
    Ok(())
}

/// `Ok(true)` si écrit, `Ok(false)` si abandonné à cause d'un arrêt demandé.
async fn write_with_retry<K: Sink>(
    sink: &mut K,
    batch: &[Record],
    settings: &Settings,
    stop: &CancellationToken,
) -> Result<bool, PipelineError> {
    let mut attempt = 1;
    loop {
        match sink.write(batch).await {
            Ok(()) => return Ok(true),
            Err(e @ SinkError::Transient(_)) if attempt < settings.max_attempts => {
                if stop.is_cancelled() {
                    return Ok(false);
                }
                tracing::warn!(error = %e, attempt, "écriture à réessayer");
                tokio::select! {
                    _ = stop.cancelled() => return Ok(false),
                    _ = sleep(backoff(settings, attempt)) => {}
                }
                attempt += 1;
            }
            Err(e) => return Err(PipelineError::Sink(e)),
        }
    }
}

fn backoff(settings: &Settings, attempt: u32) -> Duration {
    settings
        .initial_backoff
        .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)))
        .min(settings.max_backoff)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    struct FakeSource {
        pending: VecDeque<Record>,
        acked: Vec<i64>,
    }

    impl FakeSource {
        fn with(n: i64) -> Self {
            let pending = (0..n)
                .map(|offset| Record {
                    topic: "t".into(),
                    partition: 0,
                    offset,
                    payload: Some(b"{}".to_vec()),
                })
                .collect();
            Self {
                pending,
                acked: Vec::new(),
            }
        }
    }

    impl Source for FakeSource {
        async fn recv(&mut self) -> Result<Record, BoxError> {
            match self.pending.pop_front() {
                Some(r) => Ok(r),
                None => std::future::pending().await,
            }
        }
        fn ack(&mut self, records: &[Record]) -> Result<(), BoxError> {
            self.acked.extend(records.iter().map(|r| r.offset));
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeSink {
        batches: Vec<usize>,
        failures_left: u32,
        permanent: bool,
    }

    impl Sink for FakeSink {
        async fn write(&mut self, batch: &[Record]) -> Result<(), SinkError> {
            if self.permanent {
                return Err(SinkError::Permanent("schéma".into()));
            }
            if self.failures_left > 0 {
                self.failures_left -= 1;
                return Err(SinkError::Transient("base coupée".into()));
            }
            self.batches.push(batch.len());
            Ok(())
        }
    }

    async fn run_for(
        source: &mut FakeSource,
        sink: &mut FakeSink,
        settings: Settings,
        time: Duration,
    ) -> Result<(), PipelineError> {
        let stop = CancellationToken::new();
        let timer = stop.clone();
        let (result, ()) = tokio::join!(run(source, sink, &settings, stop), async move {
            sleep(time).await;
            timer.cancel();
        });
        result
    }

    fn small() -> Settings {
        Settings {
            max_records: 4,
            ..Settings::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn flushes_by_size_then_by_delay() {
        let (mut src, mut sink) = (FakeSource::with(10), FakeSink::default());
        run_for(&mut src, &mut sink, small(), Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(sink.batches, [4, 4, 2]);
        assert_eq!(src.acked, (0..10).collect::<Vec<_>>());
    }

    #[tokio::test(start_paused = true)]
    async fn flushes_pending_batch_on_stop() {
        let (mut src, mut sink) = (FakeSource::with(3), FakeSink::default());
        let settings = Settings {
            max_delay: Duration::from_secs(60),
            ..small()
        };
        run_for(&mut src, &mut sink, settings, Duration::from_millis(10))
            .await
            .unwrap();
        assert_eq!(sink.batches, [3]);
        assert_eq!(src.acked, [0, 1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn retries_transient_errors() {
        let mut src = FakeSource::with(4);
        let mut sink = FakeSink {
            failures_left: 3,
            ..FakeSink::default()
        };
        run_for(&mut src, &mut sink, small(), Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(sink.batches, [4]);
        assert_eq!(src.acked.len(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn never_acks_on_permanent_error() {
        let mut src = FakeSource::with(4);
        let mut sink = FakeSink {
            permanent: true,
            ..FakeSink::default()
        };
        let result = run_for(&mut src, &mut sink, small(), Duration::from_secs(1)).await;
        assert!(matches!(
            result,
            Err(PipelineError::Sink(SinkError::Permanent(_)))
        ));
        assert!(src.acked.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn stop_during_outage_does_not_ack() {
        let mut src = FakeSource::with(4);
        let mut sink = FakeSink {
            failures_left: u32::MAX,
            ..FakeSink::default()
        };
        run_for(&mut src, &mut sink, small(), Duration::from_millis(500))
            .await
            .unwrap();
        assert!(src.acked.is_empty());
    }
}
