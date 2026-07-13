//! Quickcheck-generated inputs driven through a curated set of
//! representative pipeline chain *shapes* (not randomly generated chain
//! structure). Complements tests/kitchen_sink.rs's
//! hand-designed chains by fuzzing the input/parameter *data* those chains
//! see, which is exactly the dimension that caught the `Cycle`
//! empty-source bug (a chain-level interaction at a specific input size
//! that no amount of hand-picking would reliably guess).
//!
//! Deliberately does not property-test real timing/`Duration` assertions:
//! reasoning about a timing test's premise is error-prone even for a single
//! hand-picked case, and auto-generating many multiplies that risk for little
//! gain over the paused-time correctness properties (termination, ordering,
//! completeness) that *are* fuzzed here.

mod common;

use futures_pipelines::{iter, PipelineExt, TryPipelineExt};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};

/// A `Vec<i32>` clamped to a small max length, so per-case cost (each case
/// builds its own Tokio runtime) stays predictable regardless of
/// quickcheck's internal size growth across a run.
#[derive(Clone, Debug)]
struct SmallVec(Vec<i32>);

impl Arbitrary for SmallVec {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut v = Vec::<i32>::arbitrary(g);
        v.truncate(20);
        SmallVec(v)
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(self.0.shrink().map(SmallVec))
    }
}

/// Like `SmallVec` but biased toward empty/near-empty, for
/// `prop_empty_and_near_empty_inputs`.
#[derive(Clone, Debug)]
struct TinyVec(Vec<i32>);

impl Arbitrary for TinyVec {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = *g.choose(&[0usize, 0, 0, 1, 1, 2, 3]).unwrap();
        let v = (0..len).map(|_| i32::arbitrary(g)).collect();
        TinyVec(v)
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(self.0.shrink().map(TinyVec))
    }
}

/// A buffer size in `1..=8`. `0` is excluded deliberately: confirmed via
/// `src/then_buffered.rs` that `buffer = 0` is a genuine, permanent hang
/// (the fill loop's `next.len() + curr.len() < buffer` condition is never
/// true, so the inner pipeline's items never get pulled and nothing ever
/// wakes the task) — not a case any of these properties should be fuzzing.
#[derive(Clone, Copy, Debug)]
struct BufSize(usize);

impl Arbitrary for BufSize {
    fn arbitrary(g: &mut Gen) -> Self {
        let n = u8::arbitrary(g);
        BufSize((n % 8) as usize + 1)
    }
}

fn nonzero_modulus(threshold: i32) -> i32 {
    threshold.unsigned_abs().max(1) as i32
}

// 1. Order-preserving sync chain vs. a plain Iterator reference.
fn prop_order_preserving_chain_matches_iterator_reference(
    input: SmallVec,
    threshold: i32,
) -> TestResult {
    let SmallVec(data) = input;
    let t = nonzero_modulus(threshold);

    let reference: Vec<i32> = data
        .iter()
        .filter(|x| **x % t != 0)
        .map(|x: &i32| x.wrapping_mul(2))
        .collect();

    let data_for_pipeline = data.clone();
    let pipeline_result: Vec<i32> = common::run_paused(async move {
        common::collect(
            iter(data_for_pipeline)
                .filter(move |x| *x % t != 0)
                .map(|x: i32| x.wrapping_mul(2)),
        )
        .await
    });

    TestResult::from_bool(pipeline_result == reference)
}

#[test]
fn order_preserving_chain_matches_iterator_reference() {
    QuickCheck::new().tests(30).quickcheck(
        prop_order_preserving_chain_matches_iterator_reference as fn(SmallVec, i32) -> TestResult,
    );
}

// 2. Same shape through then_buffered (deterministic transform, no real
// sleeping — timing is for kitchen_sink.rs's hand-designed cases, not
// generated properties). Buffer size is generated independently of input
// length, so generation naturally covers buffer smaller/larger/equal to it.
fn prop_async_ordered_chain_matches_iterator_reference(
    input: SmallVec,
    buf: BufSize,
) -> TestResult {
    let SmallVec(data) = input;
    let BufSize(buffer) = buf;

    let reference: Vec<i32> = data.iter().map(|x| x.wrapping_mul(2)).collect();

    let data_for_pipeline = data.clone();
    let pipeline_result: Vec<i32> = common::run_paused(async move {
        common::collect(
            iter(data_for_pipeline).then_buffered(buffer, |x| async move { x.wrapping_mul(2) }),
        )
        .await
    });

    TestResult::from_bool(pipeline_result == reference)
}

#[test]
fn async_ordered_chain_matches_iterator_reference() {
    QuickCheck::new().tests(30).quickcheck(
        prop_async_ordered_chain_matches_iterator_reference as fn(SmallVec, BufSize) -> TestResult,
    );
}

// 3. Unordered chain: compared as a sorted multiset, since
// then_buffered_unordered makes no ordering guarantee.
fn prop_unordered_chain_is_a_permutation(input: SmallVec, buf: BufSize) -> TestResult {
    let SmallVec(data) = input;
    let BufSize(buffer) = buf;

    let mut reference: Vec<i32> = data.iter().map(|x| x.wrapping_mul(2)).collect();
    reference.sort_unstable();

    let data_for_pipeline = data.clone();
    let mut pipeline_result: Vec<i32> = common::run_paused(async move {
        common::collect(
            iter(data_for_pipeline)
                .then_buffered_unordered(buffer, |x| async move { x.wrapping_mul(2) }),
        )
        .await
    });
    pipeline_result.sort_unstable();

    TestResult::from_bool(pipeline_result == reference)
}

#[test]
fn unordered_chain_is_a_permutation() {
    QuickCheck::new()
        .tests(30)
        .quickcheck(prop_unordered_chain_is_a_permutation as fn(SmallVec, BufSize) -> TestResult);
}

// 4. Generalizes the busy-loop-detection technique (collect_bounded) into a
// property: fuzz buffer/input-size *combinations* instead of relying on one
// hand-picked combination, the way the Zip/FlatMapBuffered/Peekable/
// Chunks/FlatMap bugs were each originally found with one specific shape.
// yield_now() is enough async structure to exercise the poll/next
// machinery without needing real (or even paused) timing.
fn prop_bounded_poll_count_never_exceeded(
    input: SmallVec,
    buf1: BufSize,
    buf2: BufSize,
) -> TestResult {
    let SmallVec(data) = input;
    let BufSize(b1) = buf1;
    let BufSize(b2) = buf2;
    let n = data.len();
    // Generous closed-form bound: a handful of polls per item per stage,
    // plus a small constant for the exhaustion-detection lag cycles every
    // stage needs (each stage takes an extra `next()` round-trip to observe
    // that its source has run out).
    let max_polls = (n + 1) * 20 + (b1 + b2) * 4 + 50;

    common::run_paused(async move {
        common::collect_bounded(
            iter(data)
                .then_buffered(b1, |x| async move {
                    tokio::task::yield_now().await;
                    x
                })
                .then_buffered_unordered(b2, |x| async move {
                    tokio::task::yield_now().await;
                    x
                }),
            max_polls,
        )
        .await
    });

    TestResult::passed()
}

#[test]
fn bounded_poll_count_never_exceeded() {
    QuickCheck::new().tests(30).quickcheck(
        prop_bounded_poll_count_never_exceeded as fn(SmallVec, BufSize, BufSize) -> TestResult,
    );
}

// 5. Empty/near-empty inputs through the same shape as property 1 — the
// generalized, combinatorial form of "empty source is a distinct code
// path": this is the shape that actually caught the Cycle bug (a
// chain-level interaction with an empty source, not a single-combinator
// unit test).
fn prop_empty_and_near_empty_inputs(input: TinyVec, threshold: i32) -> TestResult {
    let TinyVec(data) = input;
    let t = nonzero_modulus(threshold);

    let reference: Vec<i32> = data
        .iter()
        .filter(|x| **x % t != 0)
        .map(|x: &i32| x.wrapping_mul(2))
        .collect();

    let data_for_pipeline = data.clone();
    let pipeline_result: Vec<i32> = common::run_paused(async move {
        common::collect(
            iter(data_for_pipeline)
                .filter(move |x| *x % t != 0)
                .map(|x: i32| x.wrapping_mul(2)),
        )
        .await
    });

    TestResult::from_bool(pipeline_result == reference)
}

#[test]
fn empty_and_near_empty_inputs() {
    QuickCheck::new()
        .tests(30)
        .quickcheck(prop_empty_and_near_empty_inputs as fn(TinyVec, i32) -> TestResult);
}

// Map each input to a Result so the try-chains below see interleaved Ok/Err.
fn to_result(x: i32) -> Result<i32, i32> {
    if x % 2 == 0 {
        Ok(x)
    } else {
        Err(x)
    }
}

// 6. Transparent try-adaptor chain vs a Result-mapping reference: every input
// (Ok or Err) yields exactly one output in order, with the transform applied
// only to Ok values.
fn prop_try_adaptor_chain_matches_reference(input: SmallVec) -> TestResult {
    let SmallVec(data) = input;
    let results: Vec<Result<i32, i32>> = data.iter().map(|x| to_result(*x)).collect();

    let reference: Vec<Result<i32, i32>> = results
        .iter()
        .map(|r| r.map(|x| x.wrapping_mul(2).wrapping_add(1)))
        .collect();

    let results_for_pipeline = results.clone();
    let pipeline_result: Vec<Result<i32, i32>> = common::run_paused(async move {
        common::collect(
            iter(results_for_pipeline)
                .map_ok(|x| x.wrapping_mul(2))
                .and_then(|x| async move { Ok::<i32, i32>(x.wrapping_add(1)) }),
        )
        .await
    });

    TestResult::from_bool(pipeline_result == reference)
}

#[test]
fn try_adaptor_chain_matches_reference() {
    QuickCheck::new()
        .tests(30)
        .quickcheck(prop_try_adaptor_chain_matches_reference as fn(SmallVec) -> TestResult);
}

// 7. Short-circuiting terminal (try_collect) vs `Result`'s own FromIterator,
// which stops at the first Err — exactly try_collect's contract.
fn prop_try_collect_matches_result_from_iterator(input: SmallVec) -> TestResult {
    let SmallVec(data) = input;
    let results: Vec<Result<i32, i32>> = data.iter().map(|x| to_result(*x)).collect();

    let reference: Result<Vec<i32>, i32> = results.iter().cloned().collect();

    let results_for_pipeline = results.clone();
    let pipeline_result: Result<Vec<i32>, i32> =
        common::run_paused(async move { iter(results_for_pipeline).try_collect::<Vec<_>>().await });

    TestResult::from_bool(pipeline_result == reference)
}

#[test]
fn try_collect_matches_result_from_iterator() {
    QuickCheck::new()
        .tests(30)
        .quickcheck(prop_try_collect_matches_result_from_iterator as fn(SmallVec) -> TestResult);
}
