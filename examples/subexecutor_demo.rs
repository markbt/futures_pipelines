//! The "why this crate exists" demo.
//!
//! A buffered producer feeds a slow sequential consumer, run once as a
//! [`Pipeline`](futures_pipelines::Pipeline) and once as the equivalent
//! `futures::Stream`. For each item we measure the producer future's *lateness*:
//! how much longer it stayed alive than its own `sleep`, i.e. how long its work
//! sat finished-but-unobserved because nothing polled the buffered stage.
//!
//! In the stream, while the downstream `then` stage is awaiting its current
//! future the upstream `buffered` stage is never polled, so each producer's
//! result waits — sometimes hundreds of ms — before it is picked up. In the
//! pipeline, every stage's `poll` drives its inner stage unconditionally, so
//! producers are observed the instant their timers fire: lateness stays ~0.
//!
//! Run with: `cargo run --example subexecutor_demo`
//!
//! (Real runtime, real sleeps — an example can't use the test suite's paused
//! clock. Takes a couple of seconds.)

use std::time::Duration;

use futures::stream::{self, StreamExt};
use futures_pipelines::{iter, PipelineExt};
use tokio::time::{sleep, Instant};

const N: u64 = 6;

/// Producer per-item latency: `20 * v` ms (staggered).
fn producer_delay(v: u64) -> Duration {
    Duration::from_millis(20 * v)
}

/// Consumer per-item latency: `60 * v` ms (the slow sequential stage).
fn consumer_delay(v: u64) -> Duration {
    Duration::from_millis(60 * v)
}

/// Pipeline chain. Returns `(item, producer_lateness)` in delivery order.
async fn run_pipeline() -> Vec<(u64, Duration)> {
    iter(1..=N)
        .then_buffered(N as usize, |v| async move {
            let t0 = Instant::now();
            let dur = producer_delay(v);
            sleep(dur).await;
            // How much longer than `dur` this future was alive == how long its
            // result waited to be observed.
            (v, t0.elapsed().saturating_sub(dur))
        })
        .then(|(v, late)| async move {
            sleep(consumer_delay(v)).await;
            (v, late)
        })
        .collect::<Vec<_>>()
        .await
}

/// The identical chain as a `futures::Stream`.
async fn run_stream() -> Vec<(u64, Duration)> {
    stream::iter(1..=N)
        .map(|v| async move {
            let t0 = Instant::now();
            let dur = producer_delay(v);
            sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
        .buffered(N as usize)
        .then(|(v, late)| async move {
            sleep(consumer_delay(v)).await;
            (v, late)
        })
        .collect::<Vec<_>>()
        .await
}

fn max_late(results: &[(u64, Duration)]) -> Duration {
    results
        .iter()
        .map(|&(_, late)| late)
        .max()
        .unwrap_or_default()
}

#[tokio::main]
async fn main() {
    let pipeline = run_pipeline().await;
    let stream = run_stream().await;

    println!("Producer-future lateness (how long each result waited to be observed):\n");
    println!("  item    pipeline      stream");
    println!("  ----    --------    --------");
    for v in 0..N as usize {
        let (item, p_late) = pipeline[v];
        let (_, s_late) = stream[v];
        println!(
            "  {item:>4}    {:>6.1}    {:>6.1}",
            p_late.as_secs_f64() * 1e3,
            s_late.as_secs_f64() * 1e3
        );
    }
    println!("  ----    --------    --------");
    println!(
        "   max    {:>6.1}    {:>6.1}   (ms)",
        max_late(&pipeline).as_secs_f64() * 1e3,
        max_late(&stream).as_secs_f64() * 1e3
    );
    println!(
        "\nThe pipeline keeps the producers polled while the consumer works, so their\n\
         results are observed on time. The stream leaves them stalled — that is the\n\
         subexecutor problem."
    );
}
