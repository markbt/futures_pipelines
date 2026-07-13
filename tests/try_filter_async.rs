use futures_pipelines::{iter, PipelineExt, TryPipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// --- try_filter_async ---

#[tokio::test(start_paused = true)]
async fn try_filter_async_keeps_matching_ok_passes_err() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)];
    let result = iter(src)
        .try_filter_async(|x: &i32| {
            let keep = *x % 2 == 0;
            async move { keep }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(2), Err("e"), Ok(4)]);
}

#[tokio::test(start_paused = true)]
async fn try_filter_async_all_rejected_keeps_errors() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(3)];
    let result = iter(src)
        .try_filter_async(|_x: &i32| async move { false })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Err("e")]);
}

#[tokio::test(start_paused = true)]
async fn try_filter_async_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .try_filter_async(|_x: &i32| async move { true })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

// try_filter_async must drive its inner pipeline even while a downstream stage
// is slow, so an upstream buffered producer stays timely through it.
#[tokio::test(start_paused = true)]
async fn upstream_buffered_stays_timely_through_try_filter_async() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter(1u64..=6)
        .map(Ok::<u64, &str>)
        .and_then_buffered(6, |x| async move {
            let t0 = tokio::time::Instant::now();
            let dur = Duration::from_millis(20 * x);
            tokio::time::sleep(dur).await;
            Ok::<_, &str>((x, t0.elapsed().saturating_sub(dur)))
        })
        .try_filter_async(|_x: &(u64, Duration)| async move { true })
        .then(move |item| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                if let Ok((_, late)) = &item {
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(*late);
                }
                item
            }
        })
        .drain()
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "buffered producer stalled behind try_filter_async"
    );
}

// --- try_filter_map_async ---

#[tokio::test(start_paused = true)]
async fn try_filter_map_async_transforms_filters_and_passes_err() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("e"), Ok(3)];
    let result = iter(src)
        .try_filter_map_async(|x: i32| async move {
            if x == 3 {
                Err("three")
            } else if x % 2 == 0 {
                Ok(Some(x * 10))
            } else {
                Ok(None)
            }
        })
        .collect::<Vec<_>>()
        .await;
    // Ok(1)->drop, Ok(2)->Ok(20), Err("e")->pass, Ok(3)->Err("three").
    assert_eq!(result, vec![Ok(20), Err("e"), Err("three")]);
}

#[tokio::test(start_paused = true)]
async fn try_filter_map_async_all_none_keeps_errors() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(3)];
    let result = iter(src)
        .try_filter_map_async(|_x: i32| async move { Ok::<Option<i32>, &str>(None) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Err("e")]);
}

#[tokio::test(start_paused = true)]
async fn try_filter_map_async_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .try_filter_map_async(|x: i32| async move { Ok::<Option<i32>, &str>(Some(x)) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}
