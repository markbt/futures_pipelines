use futures::stream::{self, StreamExt as _};
use futures_pipelines::tokio::{from_stream_spawned, PipelineTokioExt};
use futures_pipelines::{iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// --- into_stream_spawned ---

#[tokio::test(start_paused = true)]
async fn into_stream_spawned_yields_all_items_in_order() {
    let result: Vec<i32> = iter(1..=5)
        .map(|x| x * 2)
        .into_stream_spawned(4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![2, 4, 6, 8, 10]);
}

#[tokio::test(start_paused = true)]
async fn into_stream_spawned_empty_source() {
    let result: Vec<i32> = iter([] as [i32; 0])
        .into_stream_spawned(4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// Unlike into_stream(), the driving task keeps running regardless of what's
// stacked on the resulting Stream: a subexecutor-unsafe Stream-side `.then()`
// downstream no longer stalls the pipeline's own in-flight futures, because
// they're driven independently and just queue up in the bounded channel.
#[tokio::test(start_paused = true)]
async fn into_stream_spawned_not_stalled_by_unsafe_stream_combinator_on_top() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    iter(1u64..=4)
        .then_buffered(4, |v| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * v);
            tokio::time::sleep(dur).await;
            (v, t0.elapsed().saturating_sub(dur))
        })
        .into_stream_spawned(4)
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

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "spawned driving task should keep the pipeline's futures on schedule \
         regardless of the slow Stream-side consumer stacked on top"
    );
}

// --- from_stream_spawned ---

#[tokio::test(start_paused = true)]
async fn from_stream_spawned_yields_all_items_in_order() {
    let result = from_stream_spawned(stream::iter(1..=5), 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn from_stream_spawned_empty_source() {
    let result = from_stream_spawned(stream::iter(Vec::<i32>::new()), 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// The driving task starts pulling from the source the moment this is
// called, independent of whether/when the returned pipeline ever gets
// polled — unlike from_stream(), which is fully pull-based and does
// nothing until something starts polling the pipeline it returns.
#[tokio::test(start_paused = true)]
async fn from_stream_spawned_drains_independently_of_consumption() {
    let produced_at: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let pa = Arc::clone(&produced_at);
    let t0 = Instant::now();

    let source = stream::iter(1u64..=3).then(move |v| {
        let pa = Arc::clone(&pa);
        async move {
            tokio::time::sleep(Duration::from_millis(10 * v)).await;
            pa.lock().unwrap().push(t0.elapsed());
            v
        }
    });

    let pipeline = from_stream_spawned(source, 3);

    // Don't touch `pipeline` at all for a while.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        produced_at.lock().unwrap().len(),
        3,
        "source stream should have been fully drained in the background \
         even though the pipeline was never polled"
    );

    let result = pipeline.collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3]);
}
