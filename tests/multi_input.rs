use futures_pipelines::{iter, Pipeline, PipelineExt};
use std::future::poll_fn;
use std::pin::pin;
use tokio::time::Duration;

/// Like the plain `collect` helper used elsewhere, but caps the number of
/// `poll()` calls. A combinator that spuriously wakes itself every cycle
/// (see `feedback_poll_wake_by_ref` memory / CLAUDE.md) keeps the task
/// runnable forever, which starves Tokio's `start_paused` clock from ever
/// auto-advancing — an unbounded `.await` would hang the test suite. This
/// bound turns that into a clear, fast assertion failure instead.
async fn collect_bounded<P: Pipeline>(pipeline: P, max_polls: usize) -> Vec<P::Item> {
    let mut p = pin!(pipeline);
    let mut items = Vec::new();
    let mut count = 0usize;
    poll_fn(|cx| {
        count += 1;
        assert!(
            count <= max_polls,
            "exceeded {max_polls} poll() calls without completing — likely a busy-loop \
             (spurious wake_by_ref in poll()) starving the paused clock from advancing"
        );
        let ready = p.as_mut().poll(cx);
        while let Some(item) = p.as_mut().next(cx) {
            items.push(item);
        }
        ready
    })
    .await;
    items
}

// --- chain ---

#[tokio::test(start_paused = true)]
async fn chain_yields_first_then_second() {
    let result = iter(1..=3).chain(iter(4..=6)).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3, 4, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn chain_empty_first() {
    let result = iter(0..0i32).chain(iter(1..=3)).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn chain_empty_second() {
    let result = iter(1..=3).chain(iter(0..0i32)).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn chain_both_empty() {
    let result = iter(0..0i32).chain(iter(0..0i32)).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn chain_with_async_sources() {
    let result = iter(1u64..=3)
        .then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .chain(iter(4u64..=6).then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        }))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5, 6]);
}

// --- zip ---

#[tokio::test(start_paused = true)]
async fn zip_pairs_items() {
    let result = iter(1..=3).zip(iter(10..=30)).collect::<Vec<_>>().await;
    assert_eq!(result, vec![(1, 10), (2, 11), (3, 12)]);
}

#[tokio::test(start_paused = true)]
async fn zip_stops_at_shorter_first() {
    let result = iter(1..=3).zip(iter(10..=30)).collect::<Vec<_>>().await;
    assert_eq!(result, vec![(1, 10), (2, 11), (3, 12)]);
}

#[tokio::test(start_paused = true)]
async fn zip_stops_at_shorter_second() {
    let result = iter(1..=10)
        .zip(iter([100, 200, 300]))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![(1, 100), (2, 200), (3, 300)]);
}

#[tokio::test(start_paused = true)]
async fn zip_empty_first() {
    let result = iter(0..0i32).zip(iter(1..=5)).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<(i32, i32)>::new());
}

#[tokio::test(start_paused = true)]
async fn zip_empty_second() {
    let result = iter(1..=5).zip(iter(0..0i32)).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<(i32, i32)>::new());
}

#[tokio::test(start_paused = true)]
async fn zip_both_empty() {
    let result = iter(0..0i32).zip(iter(0..0i32)).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<(i32, i32)>::new());
}

#[tokio::test(start_paused = true)]
async fn zip_both_same_length() {
    let result = iter(1..=5).zip(iter(6..=10)).collect::<Vec<_>>().await;
    assert_eq!(result, vec![(1, 6), (2, 7), (3, 8), (4, 9), (5, 10)]);
}

#[tokio::test(start_paused = true)]
async fn zip_with_async_sources() {
    // Both sides driven concurrently; pairs come out in source order.
    let result = iter(1u64..=3)
        .then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .zip(iter(10u64..=12).then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            x
        }))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![(1, 10), (2, 11), (3, 12)]);
}

// Zip::poll() must not wake_by_ref() itself just because a pair is
// buffered. A downstream sequential `.then()` only drains one item at a
// time and won't pop a new pair until its own current future resolves. With
// a single pair that's invisible (it drains the instant it's produced), so
// this uses two: pair 1 arrives and Then immediately starts a slow consumer
// future for it; pair 2 arrives while Then is still busy with pair 1 and
// sits buffered for a long stretch. If Zip keeps rescheduling itself every
// cycle while that pair sits undrained, the task never goes idle and the
// paused clock never advances — so Then's own sleep for pair 1 never fires
// either, and the whole pipeline stalls forever instead of just being late.
// Bounded via `collect_bounded` so the bug shows up as a fast assertion
// failure rather than an actual hang.
#[tokio::test(start_paused = true)]
async fn zip_does_not_busy_loop_behind_slow_then() {
    let result = collect_bounded(
        iter(1u64..=2)
            .then_buffered(2, |x| async move {
                tokio::time::sleep(Duration::from_millis(10 * x)).await;
                x
            })
            .zip(iter([10u64, 20]).then_buffered(2, |x| async move {
                tokio::time::sleep(Duration::from_millis(10 * (x / 10))).await;
                x
            }))
            .then(|pair| async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                pair
            }),
        300,
    )
    .await;
    assert_eq!(result, vec![(1, 10), (2, 20)]);
}

// --- take_until ---

#[tokio::test(start_paused = true)]
async fn take_until_stops_on_signal() {
    // Items at 10, 20, 30, 40, 50 ms; signal fires at 35 ms.
    let result = iter(1u64..=5)
        .then_buffered(5, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .take_until(tokio::time::sleep(Duration::from_millis(35)))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_until_empty_source() {
    let result = iter([] as [i32; 0])
        .take_until(tokio::time::sleep(Duration::from_millis(100)))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn take_until_source_exhausts_before_signal() {
    let result = iter(1..=3)
        .take_until(tokio::time::sleep(Duration::from_millis(100)))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_until_signal_immediately_ready() {
    let result = iter(1..=5)
        .take_until(std::future::ready(()))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}
