use futures_pipelines::{iter, PipelineExt, TryPipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// --- try_take_while (sync) ---

#[tokio::test(start_paused = true)]
async fn try_take_while_yields_prefix_and_terminates() {
    // Ok < 3 taken; Err passes through; Ok(3) fails the predicate -> terminate.
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(2), Ok(3), Ok(4)];
    let result = iter(src)
        .try_take_while(|x| *x < 3)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(1), Err("e"), Ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn try_take_while_all_pass() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(2)];
    let result = iter(src)
        .try_take_while(|x| *x < 10)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(1), Err("e"), Ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn try_take_while_immediate_fail() {
    let src: Vec<Result<i32, &str>> = vec![Ok(5), Ok(1)];
    let result = iter(src)
        .try_take_while(|x| *x < 3)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[tokio::test(start_paused = true)]
async fn try_take_while_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src).try_take_while(|_| true).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

// --- try_skip_while (sync) ---

#[tokio::test(start_paused = true)]
async fn try_skip_while_skips_prefix_yields_rest() {
    // Ok < 3 skipped; Err passes through in both phases; first Ok >= 3 + the rest.
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e1"), Ok(2), Ok(3), Ok(1)];
    let result = iter(src)
        .try_skip_while(|x| *x < 3)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Err("e1"), Ok(3), Ok(1)]);
}

#[tokio::test(start_paused = true)]
async fn try_skip_while_all_skipped() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2)];
    let result = iter(src)
        .try_skip_while(|x| *x < 10)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[tokio::test(start_paused = true)]
async fn try_skip_while_immediate_yield() {
    let src: Vec<Result<i32, &str>> = vec![Ok(5), Ok(1)];
    let result = iter(src)
        .try_skip_while(|x| *x < 3)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(5), Ok(1)]);
}

#[tokio::test(start_paused = true)]
async fn try_skip_while_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src).try_skip_while(|_| true).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

// --- try_take_while_async ---

#[tokio::test(start_paused = true)]
async fn try_take_while_async_yields_prefix() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(2), Ok(3)];
    let result = iter(src)
        .try_take_while_async(|x: &i32| {
            let keep = *x < 3;
            async move { Ok::<bool, &str>(keep) }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(1), Err("e"), Ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn try_take_while_async_predicate_error_surfaces_then_terminates() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result = iter(src)
        .try_take_while_async(|x: &i32| {
            let x = *x;
            async move {
                if x == 2 {
                    Err("bad")
                } else {
                    Ok(true)
                }
            }
        })
        .collect::<Vec<_>>()
        .await;
    // Ok(1) kept, Ok(2)'s predicate errors -> yield Err then terminate (Ok(3) unseen).
    assert_eq!(result, vec![Ok(1), Err("bad")]);
}

#[tokio::test(start_paused = true)]
async fn try_take_while_async_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .try_take_while_async(|_x: &i32| async move { Ok::<bool, &str>(true) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[tokio::test(start_paused = true)]
async fn upstream_buffered_stays_timely_through_try_take_while_async() {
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
        .try_take_while_async(|_x: &(u64, Duration)| async move { Ok::<bool, &str>(true) })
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
        "buffered producer stalled behind try_take_while_async"
    );
}

// --- try_skip_while_async ---

#[tokio::test(start_paused = true)]
async fn try_skip_while_async_skips_prefix_yields_rest() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(2), Ok(3), Ok(1)];
    let result = iter(src)
        .try_skip_while_async(|x: &i32| {
            let skip = *x < 3;
            async move { Ok::<bool, &str>(skip) }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Err("e"), Ok(3), Ok(1)]);
}

#[tokio::test(start_paused = true)]
async fn try_skip_while_async_predicate_error_surfaces_and_stops_skipping() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result = iter(src)
        .try_skip_while_async(|x: &i32| {
            let x = *x;
            async move {
                if x == 2 {
                    Err("bad")
                } else {
                    Ok(true)
                }
            }
        })
        .collect::<Vec<_>>()
        .await;
    // Ok(1) skipped, Ok(2)'s predicate errors -> yield Err + stop skipping, Ok(3) yielded.
    assert_eq!(result, vec![Err("bad"), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn try_skip_while_async_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .try_skip_while_async(|_x: &i32| async move { Ok::<bool, &str>(true) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}
