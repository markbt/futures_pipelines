//! Quantify the subexecutor win: a buffered producer feeding a slow sequential
//! consumer, run as a [`Pipeline`] versus the equivalent [`futures::Stream`].
//!
//! Both chains do identical work:
//!
//! ```text
//! source(0..N) -> buffered producer (concurrency BUFFER, each sleeps L)
//!              -> sequential consumer (`then`, each sleeps C)
//! ```
//!
//! The difference is *when the producer futures get to make progress*. In the
//! stream, `Stream::poll_next` conflates "drive internal futures" with "deliver
//! an item", so while the downstream `then` stage is awaiting its current
//! future the upstream `buffered` stage is never polled — new producer futures
//! cannot start until the consumer drains one and frees a slot. Their start
//! times are therefore throttled behind the consumer. In the pipeline, every
//! combinator's `poll` calls `inner.poll()` unconditionally, so `then_buffered`
//! keeps refilling its concurrency slots *during* the consumer's waits, and the
//! producer's latency overlaps the consumer's instead of serializing behind it.
//!
//! ## Why `BUFFER < N`
//!
//! With `BUFFER >= N` and pure `sleep` producers there is **no** wall-clock
//! difference: all N producer timers are registered on the first poll and fire
//! on schedule regardless of whether `buffered` is polled again, so the stall
//! shows up only as per-item *delivery lateness* (what the `tests/` suite
//! measures), not as extra total time. The wall-clock win appears once
//! `BUFFER < N`, where slot-refill timing — which the stream throttles behind
//! the consumer — actually gates when later producers start. The gap grows with
//! N; this bench sweeps N to show that.
//!
//! ## No paused clock
//!
//! Unlike the test suite, a benchmark measures *real* wall-clock and so cannot
//! use tokio's paused clock. The sleeps are small (single-digit ms) and N is
//! moderate; expect real runtime and some noise.

use std::time::Duration;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, SamplingMode};
use futures::stream::{self, StreamExt};
use futures_pipelines::{iter, PipelineExt};

/// Concurrency of the buffered producer stage. Deliberately `< N` (see the
/// module docs) so that slot-refill timing gates later producers' start times.
const BUFFER: usize = 4;
/// Producer per-item latency.
const PRODUCER_MS: u64 = 8;
/// Consumer (slow sequential stage) per-item latency.
const CONSUMER_MS: u64 = 2;

/// `Pipeline` version: `then_buffered` keeps refilling its slots while the
/// downstream `then` awaits, so producer latency overlaps the consumer.
async fn pipeline_chain(n: u64) {
    iter(0..n)
        .then_buffered(BUFFER, |i| async move {
            tokio::time::sleep(Duration::from_millis(PRODUCER_MS)).await;
            i
        })
        .then(|i| async move {
            tokio::time::sleep(Duration::from_millis(CONSUMER_MS)).await;
            i
        })
        .drain()
        .await;
}

/// `futures::Stream` version of the identical chain: `buffered`'s slots do not
/// refill while `then` awaits, serializing producer latency behind the consumer.
async fn stream_chain(n: u64) {
    stream::iter(0..n)
        .map(|i| async move {
            tokio::time::sleep(Duration::from_millis(PRODUCER_MS)).await;
            i
        })
        .buffered(BUFFER)
        .then(|i| async move {
            tokio::time::sleep(Duration::from_millis(CONSUMER_MS)).await;
            i
        })
        .for_each(|_| async {})
        .await;
}

fn bench_subexecutor(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();

    let mut group = c.benchmark_group("subexecutor");
    // Each iteration sleeps for tens of ms, so keep the sample count and timing
    // budget modest to bound total bench runtime. Flat sampling is criterion's
    // recommended mode for benchmarks with long per-iteration times (the linear
    // default tries to pack many iterations per sample and can't fit them here).
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(300));
    group.measurement_time(Duration::from_secs(3));

    for n in [8u64, 16, 32] {
        group.bench_with_input(BenchmarkId::new("pipeline", n), &n, |b, &n| {
            b.to_async(&rt).iter(|| pipeline_chain(n));
        });
        group.bench_with_input(BenchmarkId::new("stream", n), &n, |b, &n| {
            b.to_async(&rt).iter(|| stream_chain(n));
        });
    }

    group.finish();
}

criterion_group!(benches, bench_subexecutor);
criterion_main!(benches);
