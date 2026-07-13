use futures_pipelines::{iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// --- flatten (sequential, buffer = 1) ---

#[tokio::test(start_paused = true)]
async fn flatten_basic() {
    let result = iter([iter(vec![1i32, 2, 3]), iter(vec![4, 5]), iter(vec![6])])
        .flatten()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn flatten_empty_outer() {
    let result = iter([] as [futures_pipelines::Iter<std::vec::IntoIter<i32>>; 0])
        .flatten()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn flatten_empty_inner() {
    // Inner pipelines are non-empty in the outer, but each has no items.
    let result: Vec<i32> = iter([iter(Vec::<i32>::new()), iter(Vec::new()), iter(Vec::new())])
        .flatten()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn flatten_mixed_empty_and_nonempty() {
    let result = iter([
        iter(vec![]),
        iter(vec![1i32, 2]),
        iter(vec![]),
        iter(vec![3]),
        iter(vec![]),
    ])
    .flatten()
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn flatten_with_async_inner() {
    // Named fn so both array elements have the same concrete type.
    async fn sleep_id(x: u64) -> u64 {
        tokio::time::sleep(Duration::from_millis(x)).await;
        x
    }
    // Each inner is an async pipeline; flatten drives them sequentially.
    let result = iter([
        iter(vec![10u64, 20]).then_buffered(2, sleep_id),
        iter(vec![30u64, 40]).then_buffered(2, sleep_id),
    ])
    .flatten()
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, vec![10, 20, 30, 40]);
}

// --- flatten_buffered (concurrent) ---

#[tokio::test(start_paused = true)]
async fn flatten_buffered_delivers_all() {
    let mut result = iter([iter(vec![1i32, 2, 3]), iter(vec![4, 5]), iter(vec![6])])
        .flatten_buffered(3)
        .collect::<Vec<_>>()
        .await;
    result.sort_unstable();
    assert_eq!(result, vec![1, 2, 3, 4, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn flatten_buffered_concurrent_async() {
    // Run 4 async inner pipelines concurrently. Each takes 30 ms.
    // With buffer=4, all run at the same time → total ≈ 30 ms.
    let t0 = Instant::now();
    let mut result = iter([0u64, 1, 2, 3])
        .flat_map_buffered(4, |x| {
            iter(vec![x]).then_buffered(1, |v| async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                v
            })
        })
        .collect::<Vec<_>>()
        .await;
    result.sort_unstable();
    assert_eq!(result, vec![0, 1, 2, 3]);
    // All pipelines ran concurrently so elapsed should be ≈ 30 ms, not 120 ms.
    assert!(
        t0.elapsed() < Duration::from_millis(80),
        "expected concurrent execution but took {:?}",
        t0.elapsed()
    );
}

// --- flat_map_buffered ---

#[tokio::test(start_paused = true)]
async fn flat_map_buffered_basic() {
    let mut result = iter(1i32..=4)
        .flat_map_buffered(4, |x| iter(vec![x, x * 10]))
        .collect::<Vec<_>>()
        .await;
    result.sort_unstable();
    assert_eq!(result, vec![1, 2, 3, 4, 10, 20, 30, 40]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_buffered_empty_source() {
    let result = iter([] as [i32; 0])
        .flat_map_buffered(4, |x| iter(vec![x, x * 10]))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// Each inner pipeline's futures must complete at their scheduled time even
// while a slow downstream then() is processing.
#[tokio::test(start_paused = true)]
async fn flat_map_buffered_timeliness() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    // 4 source items, each mapped to a pipeline that runs one async future.
    // buffer = 4 so all inner pipelines start immediately.
    iter(1u64..=4)
        .flat_map_buffered(4, |x| {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * x);
            iter(vec![x]).then_buffered(1, move |v| async move {
                tokio::time::sleep(dur).await;
                (v, t0.elapsed().saturating_sub(dur))
            })
        })
        .then(move |(v, late)| {
            let ml = Arc::clone(&ml);
            async move {
                // Slow consumer.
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

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn flatten_buffered_zero_buffer_panics() {
    // buffer == 0 can make no progress; reject it eagerly rather than hang.
    let _ = iter([iter(vec![1i32, 2])]).flatten_buffered(0);
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn flat_map_buffered_zero_buffer_panics() {
    // buffer == 0 can make no progress; reject it eagerly rather than hang.
    let _ = iter(1i32..=3).flat_map_buffered(0, |x| iter(vec![x]));
}
