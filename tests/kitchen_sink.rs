//! Multi-combinator integration tests. The per-combinator files elsewhere in
//! `tests/` test one combinator (or a small family) in isolation — these
//! test realistic *chains*, since several real bugs in this crate (the
//! `Cycle` empty-source loop, the `Zip`/`FlatMapBuffered`/`Peekable`/
//! `Chunks`/`FlatMap` busy-loops behind a slow downstream `.then()`) only
//! showed up from composition, not from any single combinator in isolation.

mod common;

use futures::StreamExt as _;
#[cfg(feature = "tokio")]
use futures_pipelines::tokio::PipelineTokioExt;
use futures_pipelines::{from_stream, iter, Pipeline, PipelineExt, TryPipelineExt};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// --- (a) sync-only chain ---

// chunks(n).flat_map(|c| c.into_iter()) is a no-op on the flattened
// sequence for any n > 0 (regroup then reflatten), so the reference just
// needs to mirror everything up to that point.
#[tokio::test(start_paused = true)]
async fn sync_chain_matches_iterator_reference() {
    let input: Vec<i32> = (0..30).collect();

    let pipeline_result: Vec<i32> = iter(input.clone())
        .map(|x| x + 1)
        .filter(|x| x % 2 == 0)
        .enumerate()
        .scan(0i32, |acc, (idx, x)| {
            *acc += x;
            Some((idx, x, *acc))
        })
        .take_while(|(idx, _, _)| *idx < 10)
        .map(|(_, x, _)| x)
        .chunks(3)
        .flat_map(|chunk| chunk.into_iter())
        .collect::<Vec<_>>()
        .await;

    let reference: Vec<i32> = input
        .iter()
        .map(|x| x + 1)
        .filter(|x| x % 2 == 0)
        .enumerate()
        .scan(0i32, |acc, (idx, x)| {
            *acc += x;
            Some((idx, x, *acc))
        })
        .take_while(|(idx, _, _)| *idx < 10)
        .map(|(_, x, _)| x)
        .collect();

    assert_eq!(pipeline_result, reference);
    assert!(!reference.is_empty(), "test input must exercise the chain");
}

#[tokio::test(start_paused = true)]
async fn sync_chain_empty_source() {
    let result: Vec<i32> = iter(Vec::<i32>::new())
        .map(|x| x + 1)
        .filter(|x| x % 2 == 0)
        .enumerate()
        .scan(0i32, |acc, (idx, x)| {
            *acc += x;
            Some((idx, x, *acc))
        })
        .take_while(|(idx, _, _)| *idx < 10)
        .map(|(_, x, _)| x)
        .chunks(3)
        .flat_map(|chunk| chunk.into_iter())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// --- (b) deep subexecutor stack ---

// Stacks three different subexecutor combinators (then_buffered,
// flat_map_buffered, then_buffered_unordered) and proves the subexecutor
// timeliness invariant holds *transitively* through all of them, behind a
// slow sequential terminal — the exact shape (buffered producer + slow
// sequential consumer) that has caused every busy-loop bug found in this
// crate, but now three layers deep instead of one.
#[tokio::test(start_paused = true)]
async fn deep_subexecutor_stack_stays_timely_behind_slow_terminal() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);
    let completed = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&completed);

    common::collect_bounded(
        iter(1u64..=4)
            .then_buffered(4, |x| async move {
                let t0 = Instant::now();
                let dur = Duration::from_millis(20 * x);
                tokio::time::sleep(dur).await;
                (x, t0.elapsed().saturating_sub(dur))
            })
            .flat_map_buffered(4, |(x, late)| iter(vec![(x, late), (x + 10, late)]))
            .then_buffered_unordered(8, |(x, late)| async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                (x, late)
            })
            .then(move |(x, late)| {
                let ml = Arc::clone(&ml);
                let c = Arc::clone(&c);
                async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(late);
                    drop(m);
                    c.fetch_add(1, Ordering::Relaxed);
                    x
                }
            }),
        2000,
    )
    .await;

    assert_eq!(completed.load(Ordering::Relaxed), 8);
    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "latency leaked somewhere in the subexecutor stack"
    );
}

// --- (b2) fallible (try) subexecutor stack ---

// The try adaptors are error-transparent, so an Err must ride through two
// buffered stages and a slow sequential terminal while the Ok siblings stay
// perfectly on time — the subexecutor timeliness invariant holding
// transitively across a *fallible* chain, plus error transparency across it.
#[tokio::test(start_paused = true)]
async fn try_subexecutor_chain_stays_timely_and_transparent() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    // buffer >= item count so all launch on the first poll.
    let src: Vec<Result<u64, &str>> = vec![Ok(1), Ok(2), Err("boom"), Ok(4)];
    let result: Vec<Result<u64, &str>> = common::collect_bounded(
        iter(src)
            .map_ok(|x| x) // sync transparent stage
            .and_then_buffered(4, |x| async move {
                let t0 = Instant::now();
                let dur = Duration::from_millis(20 * x);
                tokio::time::sleep(dur).await;
                Ok::<_, &str>((x, t0.elapsed().saturating_sub(dur)))
            })
            .and_then_buffered_unordered(4, |(x, late)| async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                Ok::<_, &str>((x, late))
            })
            .then(move |item| {
                let ml = Arc::clone(&ml);
                async move {
                    // Slow sequential terminal that leaves results buffered.
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    if let Ok((_, late)) = &item {
                        let mut m = ml.lock().unwrap();
                        *m = (*m).max(*late);
                    }
                    item.map(|(x, _)| x)
                }
            }),
        2000,
    )
    .await;

    // The unordered stage means Ok order is not guaranteed; compare as a set.
    let mut got = result;
    got.sort();
    assert_eq!(got, vec![Ok(1), Ok(2), Ok(4), Err("boom")]);
    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "latency leaked through the fallible subexecutor stack"
    );
}

// The Stream/TryStream bridges are free: a TryPipeline's into_stream() *is* a
// futures TryStream, and from_stream() of a TryStream *is* a TryPipeline, with
// no bridge code specific to Result. Round-trips through both, using a
// futures::TryStreamExt method in the middle and our own on each side.
#[tokio::test(start_paused = true)]
async fn try_pipeline_bridges_to_and_from_try_stream_for_free() {
    use futures::TryStreamExt as _;

    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("e"), Ok(4)];

    // Our map_ok, then into_stream() — the result is a genuine futures TryStream,
    // so futures' own map_ok applies to it.
    let try_stream = iter(src).map_ok(|x| x * 10).into_stream().map_ok(|x| x + 1);

    // from_stream() turns it back into a TryPipeline; our map_ok applies again.
    let result: Vec<Result<i32, &str>> = from_stream(try_stream)
        .map_ok(|x| x * 2)
        .collect::<Vec<_>>()
        .await;

    assert_eq!(result, vec![Ok(22), Ok(42), Err("e"), Ok(82)]);
}

// --- (c) stream-bridge round trip ---

#[tokio::test(start_paused = true)]
async fn stream_bridge_round_trip_preserves_data() {
    let bridged = iter(1..=10).map(|x| x * 2).into_stream().map(|x| x + 1); // a real futures::StreamExt::map, proving it's a genuine Stream

    let result: Vec<i32> = from_stream(bridged)
        .filter(|x| x % 2 == 0)
        .collect::<Vec<_>>()
        .await;

    let reference: Vec<i32> = (1..=10)
        .map(|x| x * 2)
        .map(|x| x + 1)
        .filter(|x| x % 2 == 0)
        .collect();

    assert_eq!(result, reference);
}

#[cfg(feature = "tokio")]
#[tokio::test(start_paused = true)]
async fn stream_bridge_round_trip_tokio_spawned_preserves_data() {
    let bridged = iter(1..=10)
        .map(|x| x * 2)
        .into_stream_spawned(4)
        .map(|x| x + 1);

    let result: Vec<i32> = futures_pipelines::tokio::from_stream_spawned(bridged, 4)
        .filter(|x| x % 2 == 0)
        .collect::<Vec<_>>()
        .await;

    let reference: Vec<i32> = (1..=10)
        .map(|x| x * 2)
        .map(|x| x + 1)
        .filter(|x| x % 2 == 0)
        .collect();

    assert_eq!(result, reference);
}

// Proves the tokio-spawned bridges preserve timeliness as one stage in a
// longer chain, not just as the single hop tests/tokio_spawned.rs covers.
#[cfg(feature = "tokio")]
#[tokio::test(start_paused = true)]
async fn stream_bridge_tokio_spawned_stays_timely_as_one_stage_in_a_chain() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    let bridged = iter(1u64..=4)
        .then_buffered(4, |x| async move {
            let t0 = Instant::now();
            let dur = Duration::from_millis(20 * x);
            tokio::time::sleep(dur).await;
            (x, t0.elapsed().saturating_sub(dur))
        })
        .into_stream_spawned(4);

    futures_pipelines::tokio::from_stream_spawned(bridged, 4)
        .then(move |(x, late)| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(100 * x)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
            }
        })
        .drain()
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "spawned bridges should stay decoupled from consumption speed even \
         when chained through both directions"
    );
}

// --- (d) Either / boxed over real multi-stage chains ---

fn make_pipeline_boxed(use_sync_chain: bool) -> Pin<Box<dyn Pipeline<Item = u64> + Send>> {
    if use_sync_chain {
        iter(1u64..=10)
            .map(|x| x * 2)
            .filter(|x| x % 3 != 0)
            .take(5)
            .boxed()
    } else {
        iter(1u64..=3)
            .then_buffered(3, |x| async move {
                tokio::time::sleep(Duration::from_millis(10 * x)).await;
                x
            })
            .zip(iter(10u64..=12))
            .map(|(a, b)| a + b)
            .boxed()
    }
}

fn make_pipeline_either(use_sync_chain: bool) -> impl Pipeline<Item = u64> {
    if use_sync_chain {
        iter(1u64..=10)
            .map(|x| x * 2)
            .filter(|x| x % 3 != 0)
            .take(5)
            .left_pipeline()
    } else {
        iter(1u64..=3)
            .then_buffered(3, |x| async move {
                tokio::time::sleep(Duration::from_millis(10 * x)).await;
                x
            })
            .zip(iter(10u64..=12))
            .map(|(a, b)| a + b)
            .right_pipeline()
    }
}

#[tokio::test(start_paused = true)]
async fn boxed_erases_real_multi_stage_chains() {
    assert_eq!(
        make_pipeline_boxed(true).collect::<Vec<_>>().await,
        vec![2, 4, 8, 10, 14]
    );
    assert_eq!(
        make_pipeline_boxed(false).collect::<Vec<_>>().await,
        vec![11, 13, 15]
    );
}

#[tokio::test(start_paused = true)]
async fn either_erases_real_multi_stage_chains() {
    assert_eq!(
        make_pipeline_either(true).collect::<Vec<_>>().await,
        vec![2, 4, 8, 10, 14]
    );
    assert_eq!(
        make_pipeline_either(false).collect::<Vec<_>>().await,
        vec![11, 13, 15]
    );
}
