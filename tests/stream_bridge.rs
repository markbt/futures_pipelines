use futures::stream::{self, StreamExt as _};
use futures_pipelines::{from_stream, iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// --- into_stream ---

#[tokio::test(start_paused = true)]
async fn into_stream_yields_all_items_in_order() {
    let result: Vec<i32> = iter(1..=5)
        .map(|x| x * 2)
        .into_stream()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![2, 4, 6, 8, 10]);
}

#[tokio::test(start_paused = true)]
async fn into_stream_empty_source() {
    let result: Vec<i32> = iter([] as [i32; 0]).into_stream().collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}

// As long as the resulting Stream is polled promptly, the wrapped pipeline's
// own subexecutor correctness carries through the bridge unchanged.
#[tokio::test(start_paused = true)]
async fn into_stream_preserves_timeliness_when_polled_promptly() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter(1u64..=4)
        .then_buffered(4, |v| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            t0.elapsed().saturating_sub(dur)
        })
        .into_stream()
        .for_each(|late| {
            let ml = Arc::clone(&ml);
            async move {
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
            }
        })
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "into_stream() introduced lateness even under prompt consumption"
    );
}

// The bridge itself doesn't stall the pipeline, but it also can't protect
// against what's stacked on top of it once control passes to Stream-land: a
// subexecutor-unsafe combinator there reintroduces the exact problem this
// crate exists to solve.
#[tokio::test(start_paused = true)]
async fn into_stream_can_be_stalled_by_unsafe_stream_combinator_on_top() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter(1u64..=4)
        .then_buffered(4, |v| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
        .into_stream()
        // Stream-land `.then()` is sequential and subexecutor-unsafe: it
        // won't poll the upstream again until its own future resolves.
        .then(move |(v, late)| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(100 * v)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
            }
        })
        .collect::<Vec<()>>()
        .await;

    assert!(
        *max_late.lock().unwrap() >= Duration::from_millis(50),
        "expected stacking an unsafe Stream combinator to reintroduce lateness"
    );
}

// --- from_stream ---

#[tokio::test(start_paused = true)]
async fn from_stream_yields_all_items_in_order() {
    let result = from_stream(stream::iter(1..=5)).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn from_stream_empty_source() {
    let result = from_stream(stream::iter(Vec::<i32>::new()))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn from_stream_delivers_all_items_from_async_stream() {
    let result = from_stream(stream::iter(1u64..=5).then(|x| async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        x
    }))
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

// from_stream() can't retroactively fix a subexecutor problem that already
// exists inside the wrapped stream. Once wrapped, the outer Pipeline
// machinery unconditionally re-polls the whole stream on every tick (that's
// the fix!) — but that only reaches the *outermost* poll_next. If the
// staleness-causing combinator is buried *inside* the stream chain itself
// (a Stream-side `.then()` that won't re-poll its own upstream while busy),
// no amount of outer re-polling can undo that internal decision — the
// upstream `.buffered()` only gets driven when the inner `.then()` asks for
// a new item, exactly as if from_stream() were never involved at all.
#[tokio::test(start_paused = true)]
async fn from_stream_does_not_fix_preexisting_stream_staleness() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    let broken_stream = stream::iter(1u64..=4)
        .map(|v| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
        .buffered(4)
        // This Stream-side `.then()` is the actual staleness source: it
        // won't call `.buffered(4)`'s poll_next again until its own current
        // future resolves, no matter how eagerly something downstream polls
        // the stream as a whole.
        .then(move |(v, late)| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(100 * v)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
            }
        });

    from_stream(broken_stream).drain().await;

    assert!(
        *max_late.lock().unwrap() >= Duration::from_millis(50),
        "expected from_stream() to inherit staleness baked into the wrapped stream chain"
    );
}
