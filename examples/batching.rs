//! `chunks_timeout` — the batched-flush pattern (tokio feature).
//!
//! Accumulate items into batches, flushing a batch as soon as *either* it is
//! full (`max` items) *or* a fixed idle time (`dur`) has passed since the
//! batch's first item. This is the shape you reach for when writing batched
//! output: pack writes together when traffic is bursty, but never let a
//! straggler sit in a half-full batch indefinitely.
//!
//! The simulated source emits several items in a quick burst, then goes quiet
//! for a while, then emits a few more — so you see both flush reasons: the
//! burst fills batches by *size*, and the lull flushes a partial batch by
//! *timeout*.
//!
//! Run with: `cargo run --example batching --features tokio`

use std::time::{Duration, Instant};

use futures_pipelines::tokio::PipelineTokioExt;
use futures_pipelines::{unfold, PipelineExt};
use tokio::time::sleep;

const MAX: usize = 4;
const IDLE_FLUSH: Duration = Duration::from_millis(50);

#[tokio::main]
async fn main() {
    // Per-item (value, delay-before-it) schedule: a burst of 6, a 120 ms lull,
    // then 3 more.
    let schedule: Vec<(u32, u64)> = vec![
        (1, 5),
        (2, 5),
        (3, 5),
        (4, 5),
        (5, 5),
        (6, 5),
        (7, 120), // lull: the partial batch {5, 6} flushes on the timeout
        (8, 5),
        (9, 5),
    ];

    let source = unfold(0usize, move |i| {
        // Read the schedule synchronously; the future must not borrow it.
        let step = schedule.get(i).copied();
        async move {
            let (value, delay) = step?;
            sleep(Duration::from_millis(delay)).await;
            Some((value, i + 1))
        }
    });

    let start = Instant::now();
    println!("batching with max={MAX}, idle flush={IDLE_FLUSH:?}\n");

    source
        .chunks_timeout(MAX, IDLE_FLUSH)
        .for_each(|batch| {
            let reason = if batch.len() == MAX {
                "full "
            } else {
                "idle/end"
            };
            println!(
                "  [{:>4} ms] flush ({reason}): {batch:?}",
                start.elapsed().as_millis()
            );
        })
        .await;
}
