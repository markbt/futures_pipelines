use futures::stream::{self, StreamExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Results are in source order, but inner futures complete late: the sequential
// stage does not drive the inner stage while waiting for its current future,
// so each buffered future can only deliver its result once the outer stage
// asks for the next item. This is the stream subexecutor problem.
#[tokio::test(start_paused = true)]
async fn stream_buffered_then_ordering() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    let results: Vec<u64> = stream::iter(1u64..=8)
        .map(|v| async move {
            let t0 = tokio::time::Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
        .buffered(3)
        .then(move |(v, late)| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(100 * v)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
                drop(m);
                v
            }
        })
        .collect::<Vec<_>>()
        .await;

    assert_eq!(results, (1u64..=8).collect::<Vec<_>>());
    // Item 2's sleep (40 ms) fires while B1 runs (100 ms starting at t=20 ms),
    // so its continuation is delayed until t=120 ms — 80 ms late. Later items
    // are delayed by hundreds of milliseconds more.
    assert!(
        *max_late.lock().unwrap() >= Duration::from_millis(50),
        "expected stream to exhibit subexecutor problem"
    );
}
