//! Tests for the tokio-runtime extensions (`futures_pipelines::tokio`), behind
//! the `tokio` feature. Uses the paused clock (`start_paused = true`) so timer
//! behavior is deterministic.

use futures_pipelines::tokio::{from_receiver, interval, PipelineTokioExt};
use futures_pipelines::{iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// --- timeout ---

#[tokio::test(start_paused = true)]
async fn timeout_fast_source_never_errors() {
    // Gaps of 10ms are well within the 50ms timeout.
    let result = iter(1..=3)
        .then(|x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        })
        .timeout(Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(1), Ok(2), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn timeout_slow_gap_errors_then_resumes() {
    // Each item takes 100ms while the timeout is 50ms, so each gap elapses once
    // before its item arrives — but every item is still delivered, in order.
    let result = iter(1..=2)
        .then(|x| async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            x
        })
        .timeout(Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;

    let oks: Vec<i32> = result
        .iter()
        .filter_map(|r| r.as_ref().ok().copied())
        .collect();
    assert_eq!(oks, vec![1, 2], "all items delivered in order");
    assert!(
        result.iter().any(|r| r.is_err()),
        "expected at least one Elapsed for the slow gaps"
    );
}

#[tokio::test(start_paused = true)]
async fn timeout_empty_source_terminates_without_error() {
    let result: Vec<Result<i32, _>> = iter(Vec::<i32>::new())
        .timeout(Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;
    assert!(
        result.is_empty(),
        "empty source should end before any timeout"
    );
}

// --- chunks_timeout ---

#[tokio::test(start_paused = true)]
async fn chunks_timeout_flushes_full_batches_at_max() {
    // A synchronous source fills batches instantly; the long window never fires.
    let result = iter(1..=5)
        .chunks_timeout(2, Duration::from_secs(10))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![vec![1, 2], vec![3, 4], vec![5]]);
}

#[tokio::test(start_paused = true)]
async fn chunks_timeout_flushes_partial_on_deadline() {
    // Items arrive every 30ms; max=10 is never reached, so the 50ms window
    // forces partial flushes.
    let result = iter(1..=4)
        .then(|x| async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            x
        })
        .chunks_timeout(10, Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;

    let flat: Vec<i32> = result.iter().flatten().copied().collect();
    assert_eq!(flat, vec![1, 2, 3, 4], "all items delivered in order");
    assert!(
        result.len() >= 2,
        "the deadline should force partial flushes: {result:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn chunks_timeout_empty_source() {
    let result: Vec<Vec<i32>> = iter(Vec::<i32>::new())
        .chunks_timeout(3, Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;
    assert!(result.is_empty());
}

// chunks_timeout drives its inner pipeline every poll, so a buffered producer
// upstream stays on schedule even behind a slow terminal.
#[tokio::test(start_paused = true)]
async fn upstream_buffered_stays_timely_through_chunks_timeout() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter(1u64..=6)
        .then_buffered(6, |x| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * x);
            tokio::time::sleep(dur).await;
            (x, t0.elapsed().saturating_sub(dur))
        })
        .chunks_timeout(2, Duration::from_secs(10))
        .then(move |batch| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let mut m = ml.lock().unwrap();
                for (_, late) in &batch {
                    *m = (*m).max(*late);
                }
            }
        })
        .drain()
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "buffered producer stalled behind chunks_timeout"
    );
}

// --- throttle ---

#[tokio::test(start_paused = true)]
async fn throttle_spaces_items_by_dur() {
    let instants: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let ins = Arc::clone(&instants);
    let t0 = Instant::now();

    iter(1..=3)
        .throttle(Duration::from_millis(50))
        .for_each(move |_| ins.lock().unwrap().push(t0.elapsed()))
        .await;

    let times = instants.lock().unwrap().clone();
    // First item immediate, then paced 50ms apart.
    assert_eq!(
        times,
        vec![
            Duration::ZERO,
            Duration::from_millis(50),
            Duration::from_millis(100),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn throttle_empty_source() {
    let result: Vec<i32> = iter(Vec::<i32>::new())
        .throttle(Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;
    assert!(result.is_empty());
}

// --- interval ---

#[tokio::test(start_paused = true)]
async fn interval_ticks_on_period() {
    let instants: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let ins = Arc::clone(&instants);
    let t0 = Instant::now();

    interval(Duration::from_millis(100))
        .take(3)
        .for_each(move |_| ins.lock().unwrap().push(t0.elapsed()))
        .await;

    let times = instants.lock().unwrap().clone();
    // First tick immediate, then every 100ms.
    assert_eq!(
        times,
        vec![
            Duration::ZERO,
            Duration::from_millis(100),
            Duration::from_millis(200),
        ]
    );
}

// --- from_receiver ---

#[tokio::test(start_paused = true)]
async fn from_receiver_yields_sent_items_then_ends() {
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    tokio::spawn(async move {
        for i in 1..=3 {
            tx.send(i).await.unwrap();
        }
        // tx dropped here: the channel closes and the pipeline ends.
    });

    let result: Vec<i32> = from_receiver(rx).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3]);
}
