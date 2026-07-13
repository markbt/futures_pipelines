use futures_pipelines::{iter, PipelineExt, TryPipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Ordered results, and each buffered future completes at its scheduled time even
// while the sequential outer stage is active — the subexecutor property, now for
// the fallible adaptor.
#[tokio::test(start_paused = true)]
async fn and_then_buffered_ordering_and_timeliness() {
    let results: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let r = Arc::clone(&results);
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    let src: Vec<Result<u64, &str>> = (1u64..=8).map(Ok).collect();
    iter(src)
        .and_then_buffered(3, |v| async move {
            let t0 = tokio::time::Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            Ok::<_, &str>((v, t0.elapsed().saturating_sub(dur)))
        })
        .then(move |item| {
            let r = Arc::clone(&r);
            let ml = Arc::clone(&ml);
            async move {
                let (v, late) = item.unwrap();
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
        "inner stage was not driven promptly during sequential outer stage"
    );
}

// An Err keeps its source position among Ok results computed concurrently, and
// the Ok siblings still complete on time (error transparency does not disturb
// the subexecutor property). buffer >= item count so all are launched at once.
#[tokio::test(start_paused = true)]
async fn and_then_buffered_error_kept_in_position_siblings_on_time() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    let src: Vec<Result<u64, &str>> = vec![Ok(1), Ok(2), Err("boom"), Ok(4), Ok(5)];
    let result = iter(src)
        .and_then_buffered(5, |v| async move {
            let t0 = tokio::time::Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            Ok::<_, &str>((v, t0.elapsed().saturating_sub(dur)))
        })
        .then(move |item| {
            let ml = Arc::clone(&ml);
            async move {
                // Slow sequential consumer that leaves buffered results undrained.
                tokio::time::sleep(Duration::from_millis(30)).await;
                if let Ok((_, late)) = &item {
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(*late);
                }
                item.map(|(v, _)| v)
            }
        })
        .collect::<Vec<_>>()
        .await;

    assert_eq!(result, vec![Ok(1), Ok(2), Err("boom"), Ok(4), Ok(5)]);
    assert_eq!(*max_late.lock().unwrap(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn and_then_buffered_unordered_completeness() {
    let src: Vec<Result<u64, &str>> = (1u64..=6).map(Ok).collect();
    let mut result = iter(src)
        .and_then_buffered_unordered(3, |v| async move {
            // Reverse the delays so completion order differs from source order.
            tokio::time::sleep(Duration::from_millis(10 * (7 - v))).await;
            Ok::<_, &str>(v * 10)
        })
        .collect::<Vec<_>>()
        .await;
    result.sort();
    assert_eq!(result, vec![Ok(10), Ok(20), Ok(30), Ok(40), Ok(50), Ok(60)]);
}

#[tokio::test(start_paused = true)]
async fn and_then_buffered_unordered_passes_errors() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(3)];
    let mut result = iter(src)
        .and_then_buffered_unordered(3, |v| async move { Ok::<i32, &str>(v * 10) })
        .collect::<Vec<_>>()
        .await;
    result.sort();
    // Ord on Result puts all Ok before Err.
    assert_eq!(result, vec![Ok(10), Ok(30), Err("e")]);
}

#[tokio::test(start_paused = true)]
async fn and_then_buffered_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .and_then_buffered(4, |v| async move { Ok::<i32, &str>(v) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[tokio::test(start_paused = true)]
async fn and_then_buffered_unordered_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .and_then_buffered_unordered(4, |v| async move { Ok::<i32, &str>(v) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn and_then_buffered_zero_buffer_panics() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1)];
    let _ = iter(src).and_then_buffered(0, |v| async move { Ok::<i32, &str>(v) });
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn and_then_buffered_unordered_zero_buffer_panics() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1)];
    let _ = iter(src).and_then_buffered_unordered(0, |v| async move { Ok::<i32, &str>(v) });
}

// Stream comparison: the same buffered-producer + sequential-consumer shape
// built from futures::TryStreamExt DOES exhibit significant lateness, because
// the sequential `and_then` does not drive the buffered stage while it waits.
// This is the problem TryPipeline solves (contrast the ZERO lateness above).
#[tokio::test(start_paused = true)]
async fn stream_try_buffered_exhibits_lateness() {
    use futures::stream::{self, StreamExt, TryStreamExt};

    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    let results: Vec<u64> = stream::iter(1u64..=8)
        .map(|v| async move {
            let t0 = tokio::time::Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            Ok::<_, ()>((v, t0.elapsed().saturating_sub(dur)))
        })
        .buffered(3)
        .and_then(move |(v, late)| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(100 * v)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
                drop(m);
                Ok(v)
            }
        })
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    assert_eq!(results, (1u64..=8).collect::<Vec<_>>());
    assert!(
        *max_late.lock().unwrap() >= Duration::from_millis(50),
        "expected the fallible stream to exhibit the subexecutor problem"
    );
}
