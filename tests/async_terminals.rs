use futures_pipelines::{iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// --- for_each_async ---

#[tokio::test(start_paused = true)]
async fn for_each_async_visits_all_items() {
    let seen: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    iter(1u64..=5)
        .for_each_async(move |v| {
            let s = Arc::clone(&s);
            async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                s.lock().unwrap().push(v);
            }
        })
        .await;
    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn for_each_async_runs_sequentially() {
    // Each future doesn't start until the previous one resolves, so total
    // elapsed time is the sum of the sleeps, not the max.
    let t0 = Instant::now();
    iter([30u64, 20, 10])
        .for_each_async(|ms| async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        })
        .await;
    assert_eq!(t0.elapsed(), Duration::from_millis(60));
}

#[tokio::test(start_paused = true)]
async fn for_each_async_empty_source() {
    let mut count = 0usize;
    iter([] as [u64; 0])
        .for_each_async(|_| {
            count += 1;
            async move {}
        })
        .await;
    assert_eq!(count, 0);
}

// --- for_each_concurrent ---

#[tokio::test(start_paused = true)]
async fn for_each_concurrent_visits_all_items() {
    let seen: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    iter(0..5u64)
        .for_each_concurrent(5, move |v| {
            let s = Arc::clone(&s);
            async move {
                tokio::time::sleep(Duration::from_millis(50 * (v + 1))).await;
                s.lock().unwrap().push(v);
            }
        })
        .await;
    let mut result = seen.lock().unwrap().clone();
    result.sort_unstable();
    assert_eq!(result, vec![0, 1, 2, 3, 4]);
}

#[tokio::test(start_paused = true)]
async fn for_each_concurrent_runs_futures_concurrently() {
    // 4 items, each sleeping 30 ms, buffer = 4 so all run at once.
    // Elapsed should be ~30 ms, not 120 ms.
    let t0 = Instant::now();
    iter(0..4u64)
        .for_each_concurrent(4, |_| async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
        })
        .await;
    assert_eq!(t0.elapsed(), Duration::from_millis(30));
}

#[tokio::test(start_paused = true)]
async fn for_each_concurrent_empty_source() {
    let mut count = 0usize;
    iter([] as [u64; 0])
        .for_each_concurrent(4, |_| {
            count += 1;
            async move {}
        })
        .await;
    assert_eq!(count, 0);
}

// --- fold_async ---

#[tokio::test(start_paused = true)]
async fn fold_async_accumulates_in_source_order() {
    let result = iter(1u64..=5)
        .fold_async(String::new(), |mut acc, v| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            acc.push_str(&v.to_string());
            acc
        })
        .await;
    assert_eq!(result, "12345");
}

#[tokio::test(start_paused = true)]
async fn fold_async_empty_source_returns_init() {
    let result = iter([] as [u64; 0])
        .fold_async(7u64, |acc, v| async move { acc + v })
        .await;
    assert_eq!(result, 7);
}

// The source pipeline's own in-flight futures must keep advancing while
// fold_async's accumulator step is busy with a slow future — the
// subexecutor invariant applies to fold_async's inner pipeline just like
// any other combinator.
#[tokio::test(start_paused = true)]
async fn fold_async_drives_inner_pipeline_promptly() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    // 4 source items with staggered sleeps, buffer = 4 so all start at once.
    iter(1u64..=4)
        .then_buffered(4, |v| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
        .fold_async(Duration::ZERO, {
            let ml = Arc::clone(&ml);
            move |acc, (v, late)| {
                let ml = Arc::clone(&ml);
                async move {
                    // Slow accumulator step: keeps fold_async's own future
                    // occupied while later source items should still be
                    // completing on schedule in the background.
                    tokio::time::sleep(Duration::from_millis(20 * v)).await;
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(late);
                    acc.max(late)
                }
            }
        })
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "inner futures were not driven promptly during fold_async's accumulator step"
    );
}
