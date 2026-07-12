//! Exact-value tests for `Pipeline::size_hint`.
//!
//! The generic bound invariant (`lower <= actual <= upper`) is checked across
//! the whole combinator table in `tests/conformance.rs`; this file pins down
//! the exact arithmetic of the interesting cases (dividing, combining,
//! buffering) that a mere bound check would not distinguish from a sloppy
//! `(0, None)`.

use futures_pipelines::{from_stream, iter, Either, Iter, Pipeline, PipelineExt};
use std::future::poll_fn;
use std::ops::Range;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

#[test]
fn exact_preserving_hints() {
    // A range iterator is ExactSize, so the source hint is exact.
    assert_eq!(iter(0..10).size_hint(), (10, Some(10)));
    assert_eq!(iter(0..0).size_hint(), (0, Some(0)));

    // Length-preserving pass-throughs forward it unchanged.
    assert_eq!(iter(0..10).map(|x| x * 2).size_hint(), (10, Some(10)));
    assert_eq!(iter(0..10).inspect(|_| {}).size_hint(), (10, Some(10)));
    assert_eq!(iter(0..10).enumerate().size_hint(), (10, Some(10)));
}

#[test]
fn count_modifying_hints() {
    // take caps both bounds by its limit.
    assert_eq!(iter(0..10).take(3).size_hint(), (3, Some(3)));
    assert_eq!(iter(0..10).take(20).size_hint(), (10, Some(10)));

    // skip subtracts (saturating).
    assert_eq!(iter(0..10).skip(3).size_hint(), (7, Some(7)));
    assert_eq!(iter(0..10).skip(20).size_hint(), (0, Some(0)));

    // chain sums; zip takes the min.
    assert_eq!(iter(0..3).chain(iter(0..4)).size_hint(), (7, Some(7)));
    assert_eq!(iter(0..3).zip(iter(0..5)).size_hint(), (3, Some(3)));

    // chunks divides: 10 items in groups of 3 => 3 full chunks plus a partial,
    // i.e. between 3 (floor) and 4 (ceil). An exact multiple gives an exact hint.
    assert_eq!(iter(0..10).chunks(3).size_hint(), (3, Some(4)));
    assert_eq!(iter(0..9).chunks(3).size_hint(), (3, Some(3)));
}

#[test]
fn lossy_hints_keep_upper_drop_lower() {
    assert_eq!(
        iter(0..10).filter(|x| x % 2 == 0).size_hint(),
        (0, Some(10))
    );
    assert_eq!(iter(0..10).filter_map(Some).size_hint(), (0, Some(10)));
    assert_eq!(
        iter(0..10).take_while(|&x| x < 5).size_hint(),
        (0, Some(10))
    );
    assert_eq!(
        iter(0..10)
            .scan(0, |s, x| {
                *s += x;
                Some(*s)
            })
            .size_hint(),
        (0, Some(10))
    );
    // skip_while, still in the skipping phase: an unknown prefix may vanish.
    assert_eq!(
        iter(0..10).skip_while(|&x| x < 5).size_hint(),
        (0, Some(10))
    );
}

#[test]
fn expanding_and_unbounded_hints() {
    // flat_map's expansion factor is unknown until driven.
    assert_eq!(iter(0..10).flat_map(|x| vec![x, x]).size_hint(), (0, None));

    // A non-empty source cycles without bound; an empty one stays empty
    // (mirrors Iterator::cycle).
    assert_eq!(iter(0..3).cycle().size_hint(), (usize::MAX, None));
    assert_eq!(iter(0..0).cycle().size_hint(), (0, Some(0)));
}

#[test]
fn type_erasure_preserves_hint() {
    assert_eq!(iter(0..10).boxed().size_hint(), (10, Some(10)));
    assert_eq!(
        iter(0..10).map(|x| x * 2).take(4).boxed().size_hint(),
        (4, Some(4))
    );

    // Either delegates to whichever arm it holds.
    let left: Either<Iter<Range<i32>>, Iter<Range<i32>>> = Either::Left(iter(0..5));
    assert_eq!(left.size_hint(), (5, Some(5)));
    let right: Either<Iter<Range<i32>>, Iter<Range<i32>>> = Either::Right(iter(0..3));
    assert_eq!(right.size_hint(), (3, Some(3)));
}

#[test]
fn from_stream_hint() {
    // futures' stream::iter forwards the iterator's ExactSize hint, and the
    // bridge adds nothing while the buffer is empty and the stream is live.
    let p = from_stream(futures::stream::iter(0..10));
    assert_eq!(p.size_hint(), (10, Some(10)));
}

/// Buffered combinators count items that are in flight or buffered but not yet
/// delivered, so the hint tracks the *total* remaining across all future turns.
#[tokio::test(start_paused = true)]
async fn buffered_counts_inflight_and_ready() {
    let p = iter(1..=5).then_buffered(3, |v| async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        v
    });
    let mut p = pin!(p);

    // One poll pulls up to buffer=3 items into in-flight futures. Time hasn't
    // advanced, so none have completed and 2 items remain in the source.
    poll_fn(|cx| {
        let _ = p.as_mut().poll(cx);
        Poll::Ready(())
    })
    .await;
    // 3 in flight + 2 still in source = 5 items still to be delivered.
    assert_eq!(p.as_ref().get_ref().size_hint(), (5, Some(5)));

    // Let the in-flight futures resolve; they move to the ready queue but we
    // deliberately don't drain them. The total is unchanged.
    tokio::time::advance(Duration::from_millis(20)).await;
    poll_fn(|cx| {
        let _ = p.as_mut().poll(cx);
        Poll::Ready(())
    })
    .await;
    assert_eq!(p.as_ref().get_ref().size_hint(), (5, Some(5)));
}
