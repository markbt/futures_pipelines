use futures_pipelines::{try_unfold, PipelineExt, TryPipelineExt};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn try_unfold_generates_finite_ok_sequence() {
    let result = try_unfold(0u32, |n| async move {
        Ok::<_, &str>((n < 4).then_some((n, n + 1)))
    })
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, vec![Ok(0), Ok(1), Ok(2), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn try_unfold_error_surfaces_then_ends() {
    let result = try_unfold(0u32, |n| async move {
        if n == 2 {
            Err("boom")
        } else {
            Ok(Some((n, n + 1)))
        }
    })
    .collect::<Vec<_>>()
    .await;
    // Ok(0), Ok(1), then n == 2 -> Err, then done.
    assert_eq!(result, vec![Ok(0), Ok(1), Err("boom")]);
}

#[tokio::test(start_paused = true)]
async fn try_unfold_with_try_collect_short_circuits() {
    let result: Result<Vec<u32>, &str> = try_unfold(0u32, |n| async move {
        if n == 2 {
            Err("boom")
        } else {
            Ok(Some((n, n + 1)))
        }
    })
    .try_collect::<Vec<_>>()
    .await;
    assert_eq!(result, Err("boom"));
}

#[tokio::test(start_paused = true)]
async fn try_unfold_future_may_await() {
    let result: Vec<Result<u32, &str>> = try_unfold(0u32, |n| async move {
        if n < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok(Some((n * 10, n + 1)))
        } else {
            Ok(None)
        }
    })
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, vec![Ok(0), Ok(10), Ok(20)]);
}

#[tokio::test(start_paused = true)]
async fn try_unfold_empty() {
    let result = try_unfold(
        0u32,
        |_| async move { Ok::<Option<(u32, u32)>, &str>(None) },
    )
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, Vec::<Result<u32, &str>>::new());
}
