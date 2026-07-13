use futures_pipelines::{iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// --- filter_async ---

#[tokio::test(start_paused = true)]
async fn filter_async_keeps_matching() {
    let result = iter(1..=6)
        .filter_async(|x: &i32| {
            let keep = x % 2 == 0;
            async move { keep }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![2, 4, 6]);
}

#[tokio::test(start_paused = true)]
async fn filter_async_none_match() {
    let result = iter(1..=5)
        .filter_async(|_x: &i32| async move { false })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn filter_async_empty_source() {
    let result = iter(0..0)
        .filter_async(|_x: &i32| async move { true })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// filter_async must drive its inner pipeline even while a downstream stage is
// slow, so an upstream buffered producer stays timely through it.
#[tokio::test(start_paused = true)]
async fn upstream_buffered_stays_timely_through_filter_async() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter(1u64..=6)
        .then_buffered(6, |x| async move {
            let t0 = tokio::time::Instant::now();
            let dur = Duration::from_millis(20 * x);
            tokio::time::sleep(dur).await;
            (x, t0.elapsed().saturating_sub(dur))
        })
        .filter_async(|_x: &(u64, Duration)| async move { true })
        .then(move |(_, late)| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
            }
        })
        .drain()
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "buffered producer stalled behind filter_async"
    );
}

// --- filter_map_async ---

#[tokio::test(start_paused = true)]
async fn filter_map_async_transforms_and_filters() {
    let result = iter(1..=5)
        .filter_map_async(|x: i32| async move { (x % 2 == 0).then_some(x * 10) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![20, 40]);
}

#[tokio::test(start_paused = true)]
async fn filter_map_async_all_none() {
    let result = iter(1..=3)
        .filter_map_async(|_x: i32| async move { Option::<i32>::None })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn filter_map_async_empty_source() {
    let result = iter(0..0)
        .filter_map_async(|x: i32| async move { Some(x) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}
