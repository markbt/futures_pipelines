use futures::StreamExt as _;
use futures_pipelines::{iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

#[tokio::test(start_paused = true)]
async fn empty_source_yields_nothing() {
    let result = iter([] as [usize; 0])
        .then_buffered_unordered(4, |v| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            v
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<usize>::new());
}

// All in-flight items must be delivered even when the source exhausts before
// all futures complete.
#[tokio::test(start_paused = true)]
async fn delivers_all_items() {
    let mut result = iter(0..5usize)
        .then_buffered_unordered(5, |v| async move {
            tokio::time::sleep(Duration::from_millis(50 * (v as u64 + 1))).await;
            v
        })
        .collect::<Vec<_>>()
        .await;
    result.sort_unstable();
    assert_eq!(result, vec![0, 1, 2, 3, 4]);
}

// Items must arrive in completion order (fastest sleep first), not source order.
#[tokio::test(start_paused = true)]
async fn yields_in_completion_order() {
    // Source: sleep durations [200, 50, 100, 10] ms. Buffer = 4 so all start
    // at once. Expected completion order by source index: [3, 1, 2, 0].
    let sleeps = [200u64, 50, 100, 10];
    let result = iter(sleeps.into_iter().enumerate())
        .then_buffered_unordered(4, |(idx, ms)| async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            idx
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![3, 1, 2, 0]);
}

// Each buffered future must complete at its scheduled time even while the
// downstream sequential stage is busy — the subexecutor invariant in action.
#[tokio::test(start_paused = true)]
async fn timeliness() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    // 8 items with 20 ms staggered sleeps, buffer = 8 so all start immediately.
    // A slow sequential then() keeps the downstream stage occupied; the inner
    // futures must still complete on schedule.
    iter(1u64..=8)
        .then_buffered_unordered(8, |v| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
        .then(move |(v, late)| {
            let ml = Arc::clone(&ml);
            async move {
                // Slow consumer: takes as long as the inner future itself.
                tokio::time::sleep(Duration::from_millis(20 * v)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
            }
        })
        .drain()
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "inner futures were not driven promptly during sequential outer stage"
    );
}

// Baseline: futures::StreamExt::buffer_unordered exhibits the same subexecutor
// problem as buffered — inner futures stall while the outer stage is busy.
mod stream_tests {
    use super::*;
    use futures::stream;

    #[tokio::test(start_paused = true)]
    async fn stream_buffer_unordered_lateness() {
        let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
        let ml = Arc::clone(&max_late);

        stream::iter(1u64..=8)
            .map(|v| async move {
                let t0 = Instant::now();
                let dur = Duration::from_millis(20 * v);
                tokio::time::sleep(dur).await;
                (v, t0.elapsed().saturating_sub(dur))
            })
            .buffer_unordered(8)
            .for_each(move |(v, late)| {
                let ml = Arc::clone(&ml);
                async move {
                    tokio::time::sleep(Duration::from_millis(20 * v)).await;
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(late);
                }
            })
            .await;

        assert!(
            *max_late.lock().unwrap() >= Duration::from_millis(50),
            "expected stream to exhibit lateness but max_late = {:?}",
            *max_late.lock().unwrap()
        );
    }
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn then_buffered_unordered_zero_buffer_panics() {
    // buffer == 0 can make no progress; reject it eagerly rather than hang.
    let _ = iter(1i32..=3).then_buffered_unordered(0, |x| async move { x });
}
