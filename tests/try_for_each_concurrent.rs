use futures_pipelines::{iter, TryPipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn try_for_each_concurrent_runs_all_ok() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    let src: Vec<Result<u64, &str>> = (1u64..=5).map(Ok).collect();
    let result = iter(src)
        .try_for_each_concurrent(3, move |v| {
            let s = s.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                s.lock().unwrap().push(v);
                Ok::<(), &str>(())
            }
        })
        .await;
    assert_eq!(result, Ok(()));
    let mut got = seen.lock().unwrap().clone();
    got.sort();
    assert_eq!(got, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn try_for_each_concurrent_short_circuits_on_future_error() {
    // v == 2 errors immediately while the others are still sleeping; the error
    // completes first, so the terminal returns it and drops the rest.
    let src: Vec<Result<u64, &str>> = (1u64..=5).map(Ok).collect();
    let result = iter(src)
        .try_for_each_concurrent(3, |v| async move {
            if v == 2 {
                Err("boom")
            } else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(())
            }
        })
        .await;
    assert_eq!(result, Err("boom"));
}

#[tokio::test(start_paused = true)]
async fn try_for_each_concurrent_propagates_stream_error() {
    let src: Vec<Result<u64, &str>> = vec![Ok(1), Err("e"), Ok(3)];
    let result = iter(src)
        .try_for_each_concurrent(3, |_v| async move { Ok::<(), &str>(()) })
        .await;
    assert_eq!(result, Err("e"));
}

#[tokio::test(start_paused = true)]
async fn try_for_each_concurrent_empty_source() {
    let src: Vec<Result<u64, &str>> = vec![];
    let result = iter(src)
        .try_for_each_concurrent(3, |_v| async move { Ok::<(), &str>(()) })
        .await;
    assert_eq!(result, Ok(()));
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
#[allow(clippy::let_underscore_future)] // the assert fires during construction, before any future exists
fn try_for_each_concurrent_zero_buffer_panics() {
    let src: Vec<Result<u64, &str>> = vec![Ok(1)];
    let _ = iter(src).try_for_each_concurrent(0, |_v| async move { Ok::<(), &str>(()) });
}
