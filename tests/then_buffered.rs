use futures_pipelines::{iter, PipelineExt};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// --- then ---

#[tokio::test(start_paused = true)]
async fn then_empty_source() {
    let result = iter([] as [u64; 0])
        .then(|x| async move { x * 2 })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<u64>::new());
}

// --- then_buffered ---

#[tokio::test(start_paused = true)]
async fn then_buffered_empty_source() {
    let result = iter([] as [u64; 0])
        .then_buffered(4, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<u64>::new());
}

// Items still in-flight when the source exhausts must be delivered.
// Uses a buffer equal to the item count so the source is exhausted on the
// first poll, and staggered sleep durations so that later items remain
// pending after the first one is consumed.
#[tokio::test(start_paused = true)]
async fn in_flight_items_delivered() {
    let completed = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&completed);

    iter(0..5usize)
        .then_buffered(5, |v| async move {
            tokio::time::sleep(Duration::from_millis(50 * (v as u64 + 1))).await;
        })
        .then(move |()| {
            let c = Arc::clone(&c);
            async move {
                c.fetch_add(1, Ordering::Relaxed);
            }
        })
        .drain()
        .await;

    assert_eq!(completed.load(Ordering::Relaxed), 5);
}

// Results are delivered in source order, and each buffered future completes
// at its scheduled time even while the sequential outer stage is active.
// Because poll() always drives the inner stage, the inner futures are never
// stalled waiting for the outer stage to ask for its next item.
#[tokio::test(start_paused = true)]
async fn ordering_and_timeliness() {
    let results: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let r = Arc::clone(&results);
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter(1u64..=8)
        .then_buffered(3, |v| async move {
            let t0 = tokio::time::Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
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
        "inner stage was not driven promptly during sequential outer stage"
    );
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn then_buffered_zero_buffer_panics() {
    // buffer == 0 can make no progress; reject it eagerly rather than hang.
    let _ = iter(1i32..=3).then_buffered(0, |x| async move { x });
}
