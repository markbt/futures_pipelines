use futures_pipelines::{iter, Pipeline, PipelineExt};
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;
use tokio::time::Duration;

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

// --- peekable ---

#[tokio::test(start_paused = true)]
async fn peekable_collects_all_items() {
    let result = iter(1..=5).peekable().collect().await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn peekable_empty_source() {
    let result = iter(0..0i32).peekable().collect().await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn peekable_peek_does_not_consume() {
    // Verify that peek() returns the same value that next() subsequently yields.
    let mut p = pin!(iter(1i32..=3).peekable());
    let mut peeked = Vec::new();
    let mut consumed = Vec::new();

    poll_fn(|cx| {
        let ready = p.as_mut().poll(cx);
        loop {
            // Copy the peeked value so the borrow ends before calling next().
            match p.as_mut().peek().copied() {
                Some(v) => {
                    peeked.push(v);
                    consumed.push(p.as_mut().next(cx).unwrap());
                }
                None => break,
            }
        }
        ready
    })
    .await;

    assert_eq!(peeked, vec![1, 2, 3]);
    assert_eq!(consumed, vec![1, 2, 3]);
    assert_eq!(peeked, consumed);
}

#[tokio::test(start_paused = true)]
async fn peekable_multiple_peeks_same_item() {
    // Peeking multiple times without consuming returns the same item.
    let mut p = pin!(iter([42i32]).peekable());

    poll_fn(|cx| {
        let _ = p.as_mut().poll(cx);

        let first_peek = p.as_mut().peek().copied();
        let second_peek = p.as_mut().peek().copied();
        assert_eq!(first_peek, Some(42));
        assert_eq!(second_peek, Some(42));

        let consumed = p.as_mut().next(cx);
        assert_eq!(consumed, Some(42));

        // After consuming, peek returns None until the next poll fills the buffer.
        assert_eq!(p.as_mut().peek(), None);

        Poll::Ready(())
    })
    .await;
}

// Peekable::poll() must not wake_by_ref() itself just because it has a
// buffered item. A downstream sequential `.then()` won't drain it until its
// own current future resolves; if Peekable keeps rescheduling itself in the
// meantime, the task never goes idle and the paused clock never advances —
// so `.then()`'s own sleep never fires either. Two items so the second one
// sits buffered while `.then()` is busy with the first (a single item would
// drain the instant it's produced, never exercising the bug).
#[tokio::test(start_paused = true)]
async fn peekable_does_not_busy_loop_behind_slow_then() {
    let result = collect_bounded(
        iter(1u64..=2)
            .then_buffered(2, |x| async move {
                tokio::time::sleep(Duration::from_millis(10 * x)).await;
                x
            })
            .peekable()
            .then(|x| async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                x
            }),
        300,
    )
    .await;
    assert_eq!(result, vec![1, 2]);
}

// --- chunks ---

#[tokio::test(start_paused = true)]
async fn chunks_exact_division() {
    let result = iter(1..=6).chunks(3).collect().await;
    assert_eq!(result, vec![vec![1, 2, 3], vec![4, 5, 6]]);
}

#[tokio::test(start_paused = true)]
async fn chunks_partial_last_chunk() {
    let result = iter(1..=7).chunks(3).collect().await;
    assert_eq!(result, vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]);
}

#[tokio::test(start_paused = true)]
async fn chunks_size_larger_than_source() {
    let result = iter(1..=3).chunks(10).collect().await;
    assert_eq!(result, vec![vec![1, 2, 3]]);
}

#[tokio::test(start_paused = true)]
async fn chunks_size_one() {
    let result = iter(1..=4).chunks(1).collect().await;
    assert_eq!(result, vec![vec![1], vec![2], vec![3], vec![4]]);
}

#[tokio::test(start_paused = true)]
async fn chunks_empty_source() {
    let result = iter(0..0i32).chunks(3).collect().await;
    assert_eq!(result, Vec::<Vec<i32>>::new());
}

#[tokio::test(start_paused = true)]
async fn chunks_with_async_inner() {
    let result = iter(1u64..=7)
        .then_buffered(7, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        })
        .chunks(3)
        .collect()
        .await;
    assert_eq!(result, vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]);
}

// Chunks::poll() must not wake_by_ref() itself just because a full (or
// final partial) chunk is buffered. A downstream sequential `.then()` won't
// drain it until its own current future resolves; if Chunks keeps
// rescheduling itself in the meantime, the task never goes idle and the
// paused clock never advances. Two chunks so the second sits buffered while
// `.then()` is busy with the first.
#[tokio::test(start_paused = true)]
async fn chunks_does_not_busy_loop_behind_slow_then() {
    let result = collect_bounded(
        iter(1u64..=4)
            .then_buffered(4, |x| async move {
                tokio::time::sleep(Duration::from_millis(10 * x)).await;
                x
            })
            .chunks(2)
            .then(|chunk| async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                chunk
            }),
        300,
    )
    .await;
    assert_eq!(result, vec![vec![1, 2], vec![3, 4]]);
}
