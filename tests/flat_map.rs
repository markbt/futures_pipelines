use futures_pipelines::{iter, Pipeline, PipelineExt};
use std::future::poll_fn;
use std::pin::pin;
use std::time::Duration;

/// Like the plain `collect` helper used elsewhere, but caps the number of
/// `poll()` calls, turning a busy-loop (spurious `wake_by_ref` in `poll()`)
/// into a fast assertion failure instead of a hang.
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

#[tokio::test(start_paused = true)]
async fn flat_map_yields_all_items() {
    let result = iter(1i32..=3)
        .flat_map(|x| [x, x * 10])
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 10, 2, 20, 3, 30]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_preserves_inner_order() {
    // Items within each inner iterator must arrive in order.
    let result = iter(0u32..3)
        .flat_map(|x| x * 10..x * 10 + 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![0, 1, 2, 3, 10, 11, 12, 13, 20, 21, 22, 23]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_with_some_empty_inner() {
    // Source items that map to empty iterators must be skipped silently.
    let result = iter(0i32..=4)
        .flat_map(|x| if x % 2 == 0 { vec![x] } else { vec![] })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![0, 2, 4]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_all_empty_inner() {
    let result = iter(1..=3)
        .flat_map(|_| Vec::<i32>::new())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn flat_map_empty_source() {
    let result = iter([] as [i32; 0])
        .flat_map(|x| [x, x + 1])
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn flat_map_single_item_single_expansion() {
    let result = iter([42i32]).flat_map(|x| [x]).collect::<Vec<_>>().await;
    assert_eq!(result, vec![42]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_with_string_expansion() {
    let result = iter(["hello world", "foo bar"])
        .flat_map(|s| s.split_whitespace().map(str::to_owned))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec!["hello", "world", "foo", "bar"]);
}

// FlatMap must work correctly when the inner source is an async pipeline.
#[tokio::test(start_paused = true)]
async fn flat_map_with_async_inner() {
    let result = iter(1u32..=4)
        .then_buffered(4, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        })
        .flat_map(|x| [x, x * 10])
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 10, 2, 20, 3, 30, 4, 40]);
}

// Feeding flat_map into a terminal.
#[tokio::test(start_paused = true)]
async fn flat_map_count() {
    let n = iter(1..=5).flat_map(|x| 0..x).count().await;
    // 1 + 2 + 3 + 4 + 5 = 15 items
    assert_eq!(n, 15);
}

// FlatMap::poll() must not wake_by_ref() itself just because it still has a
// non-empty inner iterator and the outer source has finished. A downstream
// sequential `.then()` won't drain the remaining items until its own
// current future resolves; if FlatMap keeps rescheduling itself in the
// meantime, the task never goes idle and the paused clock never advances —
// so `.then()`'s own sleep never fires either. The outer source here is a
// single-item then_buffered so it becomes Ready quickly, while the 3-item
// inner iterator it expands into still has 2 undrained items once `.then()`
// starts its slow first future — exactly the state that must not busy-loop.
#[tokio::test(start_paused = true)]
async fn flat_map_does_not_busy_loop_behind_slow_then() {
    let result = collect_bounded(
        iter([1u64])
            .then_buffered(1, |_| async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                vec![10u64, 20, 30]
            })
            .flat_map(|v| v.into_iter())
            .then(|x| async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                x
            }),
        300,
    )
    .await;
    assert_eq!(result, vec![10, 20, 30]);
}
