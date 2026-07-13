use futures_pipelines::{iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn buffered_preserves_order() {
    let result = iter((1u64..=5).map(|x| async move { x * 2 }))
        .buffered(3)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![2, 4, 6, 8, 10]);
}

// Outputs in source order, and each future completes at its scheduled time even
// while the sequential outer stage is active — the subexecutor property, for a
// pipeline that already yields futures.
#[tokio::test(start_paused = true)]
async fn buffered_ordering_and_timeliness() {
    let results: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let r = Arc::clone(&results);
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter((1u64..=8).map(|v| async move {
        let t0 = tokio::time::Instant::now();
        let dur = Duration::from_millis(20 * v);
        tokio::time::sleep(dur).await;
        (v, t0.elapsed().saturating_sub(dur))
    }))
    .buffered(3)
    .then(move |(v, late)| {
        let r = Arc::clone(&r);
        let ml = Arc::clone(&ml);
        async move {
            tokio::time::sleep(Duration::from_millis(100 * v)).await;
            let mut m = ml.lock().unwrap();
            *m = (*m).max(late);
            drop(m);
            r.lock().unwrap().push(v);
        }
    })
    .drain()
    .await;

    assert_eq!(*results.lock().unwrap(), (1u64..=8).collect::<Vec<_>>());
    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "future stage was not driven promptly during sequential outer stage"
    );
}

#[tokio::test(start_paused = true)]
async fn buffered_unordered_completeness() {
    let mut result = iter((1u64..=6).map(|v| async move {
        // Reverse the delays so completion order differs from source order.
        tokio::time::sleep(Duration::from_millis(10 * (7 - v))).await;
        v * 10
    }))
    .buffered_unordered(3)
    .collect::<Vec<_>>()
    .await;
    result.sort();
    assert_eq!(result, vec![10, 20, 30, 40, 50, 60]);
}

#[tokio::test(start_paused = true)]
async fn buffered_empty_source() {
    let result = iter((0..0u64).map(|x| async move { x }))
        .buffered(4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<u64>::new());
}

#[tokio::test(start_paused = true)]
async fn buffered_unordered_empty_source() {
    let result = iter((0..0u64).map(|x| async move { x }))
        .buffered_unordered(4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<u64>::new());
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn buffered_zero_buffer_panics() {
    let _ = iter((1u64..=3).map(|x| async move { x })).buffered(0);
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn buffered_unordered_zero_buffer_panics() {
    let _ = iter((1u64..=3).map(|x| async move { x })).buffered_unordered(0);
}
