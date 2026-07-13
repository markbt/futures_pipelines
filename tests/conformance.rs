//! Generic protocol-conformance harness.
//!
//! The per-combinator test files check each combinator's specific behavior
//! (including timing); `tests/property_chains.rs` fuzzes *data* through
//! curated chain shapes; `tests/kitchen_sink.rs` checks hand-designed
//! *compositions*. This file is the fourth, orthogonal layer: it drives a
//! *table* of combinators through one shared driver that mechanically
//! asserts the `Pipeline` behavioral contract — the two invariants (spelled
//! out below) that the type system does not enforce.
//!
//! Every historical bug in this crate was a violation of that contract
//! (`Zip`/`Peekable`/`Chunks`/`FlatMap`/`FlatMapBuffered` busy-looping
//! behind a slow downstream; `Cycle` restarting forever on an empty source;
//! `ThenBuffered` reporting completion while results were still buffered;
//! `Take` failing to wake when its limit was hit). Each was originally found
//! by hand-crafting the one scenario that exposed it. This harness encodes
//! those checks once and runs them against every combinator, so a regression
//! (or a new combinator that gets the protocol wrong) is caught uniformly
//! rather than depending on someone remembering to write the bespoke case.
//!
//! Two invariants are checked, in two drive scenarios each:
//!
//! * **No premature completion** — `poll()` must never return `Ready(())` in
//!   a turn where the subsequent `next()` drain still yields an item. This is
//!   exactly what `settle`'s `has_pending` argument encodes; the check would
//!   catch a mis-computed one.
//! * **Termination / no busy-loop** — the pipeline reaches `Ready(())` within
//!   a generous poll-count cap. A combinator that self-wakes spuriously keeps
//!   the task perpetually runnable, starves the paused clock, and trips the
//!   cap (a fast, clear failure instead of a hang).
//!
//! The two scenarios per combinator:
//!
//! 1. **Isolated**, drained eagerly every turn.
//! 2. **Behind a slow sequential downstream** (`.then()` + a paused sleep) —
//!    the composition under which the busy-loops historically appeared: the
//!    downstream holds one item and is `Pending` on its timer while the
//!    combinator under test has results buffered. A spurious self-wake there
//!    starves the paused clock so the sleep never fires and the cap trips.
//!    The 1ms sleep is a *mechanism* for creating that clock-dependent
//!    backpressure, not a timing assertion — this file deliberately asserts
//!    only termination and the delivered item-set, never lateness (timing is
//!    verified in the hand-written per-combinator tests instead).

use futures_pipelines::{
    iter, merge_all, try_unfold, unfold, Pipeline, PipelineExt, TryPipelineExt,
};
use std::future::poll_fn;
use std::future::ready;
use std::pin::pin;
use std::time::Duration;

/// Whether a combinator guarantees output order (compare exactly) or not
/// (compare as a sorted multiset — e.g. `then_buffered_unordered`,
/// `flat_map_buffered`/`flatten_buffered` with buffer > 1).
#[derive(Clone, Copy)]
enum Order {
    Exact,
    Sorted,
}

/// Drive a pipeline to completion, asserting the two structural invariants
/// every turn. Returns the collected items.
async fn drive<P: Pipeline>(pipeline: P, max_polls: usize) -> Vec<P::Item> {
    let mut p = pin!(pipeline);
    let mut items = Vec::new();
    let mut polls = 0usize;
    poll_fn(|cx| {
        polls += 1;
        assert!(
            polls <= max_polls,
            "busy-loop / non-termination: exceeded {max_polls} poll() calls without \
             completing — a spurious self-wake in poll() keeps the task runnable and \
             starves the paused clock from advancing"
        );
        let ready = p.as_mut().poll(cx);
        let before = items.len();
        while let Some(item) = p.as_mut().next(cx) {
            items.push(item);
        }
        let yielded = items.len() > before;
        assert!(
            !(ready.is_ready() && yielded),
            "premature completion: poll() returned Ready(()) in a turn whose next() \
             drain still yielded {} item(s) — poll() must stay Pending while items remain",
            items.len() - before
        );
        ready
    })
    .await;
    items
}

fn compare<T: Clone + Ord + std::fmt::Debug>(
    label: &str,
    scenario: &str,
    mut got: Vec<T>,
    expected: &[T],
    order: Order,
) {
    let matches = match order {
        Order::Exact => got == expected,
        Order::Sorted => {
            got.sort();
            let mut exp = expected.to_vec();
            exp.sort();
            got == exp
        }
    };
    assert!(
        matches,
        "[{label} / {scenario}] delivered item-set mismatch:\n  got:      {got:?}\n  \
         expected: {expected:?}"
    );
}

/// Assert `size_hint`, captured on a pristine pipeline, brackets the true item
/// count `actual` (the fully-drained length). This is the `size_hint` analogue
/// of the structural invariants `drive` checks: one assertion inherited by
/// every combinator in the table, catching any bound that is too tight (lower
/// too high) or unsound (upper too low).
fn assert_size_hint(label: &str, scenario: &str, hint: (usize, Option<usize>), actual: usize) {
    let (lo, hi) = hint;
    assert!(
        lo <= actual,
        "[{label} / {scenario}] size_hint lower bound {lo} exceeds actual item count {actual}"
    );
    if let Some(hi) = hi {
        assert!(
            actual <= hi,
            "[{label} / {scenario}] size_hint upper bound {hi} below actual item count {actual}"
        );
    }
}

/// Run both scenarios for one combinator construction and assert conformance.
/// `build` is called afresh per scenario so each gets a pristine pipeline.
async fn assert_conforms<T, P, B>(label: &str, build: B, expected: Vec<T>, order: Order)
where
    T: Clone + Ord + std::fmt::Debug,
    P: Pipeline<Item = T>,
    B: Fn() -> P,
{
    // Generous: a handful of polls per item, plus slack for the
    // exhaustion-detection lag every stage needs (each stage takes an extra
    // `next()` round-trip to observe its source has run out) and the
    // downstream `.then()`'s own cycles.
    let cap = (expected.len() + 1) * 40 + 100;

    assert_size_hint(label, "isolated", build().size_hint(), expected.len());
    let got = drive(build(), cap).await;
    compare(label, "isolated", got, &expected, order);

    let slow = build().then(|item| async move {
        tokio::time::sleep(Duration::from_millis(1)).await;
        item
    });
    assert_size_hint(label, "slow-downstream", slow.size_hint(), expected.len());
    let got = drive(slow, cap).await;
    compare(label, "slow-downstream", got, &expected, order);
}

#[tokio::test(start_paused = true)]
async fn conformance() {
    // --- simple stateless / pass-through adaptors ---
    assert_conforms(
        "map",
        || iter(1..=5).map(|x| x * 2),
        vec![2, 4, 6, 8, 10],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "filter",
        || iter(1..=5).filter(|x| x % 2 == 0),
        vec![2, 4],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "filter_map",
        || iter(1..=5).filter_map(|x| (x % 2 == 0).then_some(x * 10)),
        vec![20, 40],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "enumerate",
        || iter(1..=5).enumerate(),
        vec![(0usize, 1), (1, 2), (2, 3), (3, 4), (4, 5)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "inspect",
        || iter(1..=5).inspect(|_| {}),
        vec![1, 2, 3, 4, 5],
        Order::Exact,
    )
    .await;

    // --- bounded / short-circuiting adaptors (wake-on-boundary class) ---
    assert_conforms("take", || iter(1..=5).take(3), vec![1, 2, 3], Order::Exact).await;
    assert_conforms("skip", || iter(1..=5).skip(2), vec![3, 4, 5], Order::Exact).await;
    assert_conforms(
        "take_while",
        || iter(1..=5).take_while(|x| *x < 4),
        vec![1, 2, 3],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "skip_while",
        || iter(1..=5).skip_while(|x| *x < 3),
        vec![3, 4, 5],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "scan",
        || {
            iter(1..=5).scan(0i32, |acc, x| {
                *acc += x;
                Some(*acc)
            })
        },
        vec![1, 3, 6, 10, 15],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "take_until (signal never fires)",
        || iter(1..=5).take_until(std::future::pending::<()>()),
        vec![1, 2, 3, 4, 5],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "fuse",
        || iter(1..=5).fuse(),
        vec![1, 2, 3, 4, 5],
        Order::Exact,
    )
    .await;

    // --- historically busy-looping adaptors (the slow-downstream scenario
    //     is the one that surfaced these) ---
    assert_conforms(
        "chunks",
        || iter(1..=5).chunks(2),
        vec![vec![1, 2], vec![3, 4], vec![5]],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "zip (shorter second side)",
        || iter(1..=5).zip(iter(10..=12)),
        vec![(1, 10), (2, 11), (3, 12)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "peekable",
        || iter(1..=5).peekable(),
        vec![1, 2, 3, 4, 5],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "flat_map",
        || iter(1..=5).flat_map(|x| vec![x, x * 10]),
        vec![1, 10, 2, 20, 3, 30, 4, 40, 5, 50],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "chain",
        || iter(1..=5).chain(iter(6..=7)),
        vec![1, 2, 3, 4, 5, 6, 7],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "merge",
        || iter(1..=3).merge(iter(10..=12)),
        vec![1, 2, 3, 10, 11, 12],
        Order::Sorted,
    )
    .await;
    assert_conforms(
        "merge_all(3)",
        || merge_all(vec![iter(vec![1, 2]), iter(vec![3, 4]), iter(vec![5, 6])]),
        vec![1, 2, 3, 4, 5, 6],
        Order::Sorted,
    )
    .await;

    // --- flatten family ---
    assert_conforms(
        "flatten (sequential)",
        || iter(vec![iter(1..=2), iter(3..=4)]).flatten(),
        vec![1, 2, 3, 4],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "flatten_buffered(2)",
        || iter(vec![iter(1..=2), iter(3..=4)]).flatten_buffered(2),
        vec![1, 2, 3, 4],
        Order::Sorted,
    )
    .await;
    assert_conforms(
        "flat_map_buffered(2)",
        || iter(1..=3).flat_map_buffered(2, |x| iter(vec![x, x * 10])),
        vec![1, 10, 2, 20, 3, 30],
        Order::Sorted,
    )
    .await;

    // --- subexecutor combinators (the settle() sites) ---
    assert_conforms(
        "then_buffered(2)",
        || iter(1..=5).then_buffered(2, |x| async move { x * 2 }),
        vec![2, 4, 6, 8, 10],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "then_buffered_unordered(3)",
        || iter(1..=5).then_buffered_unordered(3, |x| async move { x * 2 }),
        vec![2, 4, 6, 8, 10],
        Order::Sorted,
    )
    .await;
    assert_conforms(
        "buffered(2)",
        || iter((1..=5).map(|x| async move { x * 2 })).buffered(2),
        vec![2, 4, 6, 8, 10],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "buffered_unordered(3)",
        || iter((1..=5).map(|x| async move { x * 2 })).buffered_unordered(3),
        vec![2, 4, 6, 8, 10],
        Order::Sorted,
    )
    .await;

    // --- async predicate/mapping adaptors (sequential subexecutor) ---
    assert_conforms(
        "filter_async",
        || {
            iter(1..=5).filter_async(|x: &i32| {
                let keep = x % 2 == 0;
                async move { keep }
            })
        },
        vec![2, 4],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "filter_map_async",
        || iter(1..=5).filter_map_async(|x: i32| async move { (x % 2 == 0).then_some(x * 10) }),
        vec![20, 40],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "take_while_async",
        || {
            iter(1..=5).take_while_async(|x: &i32| {
                let keep = *x < 4;
                async move { keep }
            })
        },
        vec![1, 2, 3],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "skip_while_async",
        || {
            iter(1..=5).skip_while_async(|x: &i32| {
                let skip = *x < 3;
                async move { skip }
            })
        },
        vec![3, 4, 5],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "scan_async",
        || {
            iter(1..=5).scan_async(0i32, |acc, x| {
                *acc += x;
                let out = *acc;
                async move { Some(out) }
            })
        },
        vec![1, 3, 6, 10, 15],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "unfold (finite)",
        || unfold(0i32, |n| async move { (n < 5).then_some((n, n + 1)) }),
        vec![0, 1, 2, 3, 4],
        Order::Exact,
    )
    .await;

    // --- fallible (try) adaptors: driven over `Result` items, including
    //     sources that interleave Ok/Err, to prove error-transparent adaptors
    //     uphold the poll/next protocol just like their infallible analogs. ---
    assert_conforms(
        "map_ok",
        || iter(1..=5).map(Ok::<i32, ()>).map_ok(|x| x * 2),
        vec![Ok(2), Ok(4), Ok(6), Ok(8), Ok(10)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "map_ok (interleaved Ok/Err)",
        || iter(vec![Ok(1), Err("e"), Ok(3)]).map_ok(|x: i32| x * 2),
        vec![Ok(2), Err("e"), Ok(6)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "map_err (interleaved Ok/Err)",
        || iter(vec![Ok(1), Err(2), Ok(3)]).map_err(|e: i32| e * 100),
        vec![Ok(1), Err(200), Ok(3)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "err_into (interleaved Ok/Err)",
        || iter(vec![Ok(1i64), Err(2i32), Ok(3)]).err_into::<i64>(),
        vec![Ok(1i64), Err(2i64), Ok(3)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "inspect_ok (interleaved Ok/Err)",
        || iter(vec![Ok(1), Err("e"), Ok(3)]).inspect_ok(|_: &i32| {}),
        vec![Ok(1), Err("e"), Ok(3)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "inspect_err (interleaved Ok/Err)",
        || iter(vec![Ok(1), Err("e"), Ok(3)]).inspect_err(|_: &&str| {}),
        vec![Ok(1), Err("e"), Ok(3)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_filter (interleaved Ok/Err)",
        || iter(vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)]).try_filter(|x: &i32| x % 2 == 0),
        vec![Ok(2), Err("e"), Ok(4)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_filter_map (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Ok(2), Err("e"), Ok(3)])
                .try_filter_map(|x: i32| Ok((x % 2 == 0).then_some(x * 10)))
        },
        vec![Ok(20), Err("e")],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "and_then (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Err("e"), Ok(3)])
                .and_then(|x: i32| async move { Ok::<_, &str>(x * 2) })
        },
        vec![Ok(2), Err("e"), Ok(6)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "or_else (interleaved Ok/Err)",
        || iter(vec![Ok(1), Err(2), Ok(3)]).or_else(|e: i32| async move { Ok::<_, ()>(e * 100) }),
        vec![Ok(1), Ok(200), Ok(3)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "and_then_buffered(2) (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Err("e"), Ok(3)])
                .and_then_buffered(2, |x: i32| async move { Ok::<_, &str>(x * 2) })
        },
        vec![Ok(2), Err("e"), Ok(6)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "and_then_buffered_unordered(3) (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Err("e"), Ok(3)])
                .and_then_buffered_unordered(3, |x: i32| async move { Ok::<_, &str>(x * 2) })
        },
        vec![Ok(2), Err("e"), Ok(6)],
        Order::Sorted,
    )
    .await;
    assert_conforms(
        "try_filter_async (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)]).try_filter_async(|x: &i32| {
                let keep = x % 2 == 0;
                async move { keep }
            })
        },
        vec![Ok(2), Err("e"), Ok(4)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_filter_map_async (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Ok(2), Err("e"), Ok(3)]).try_filter_map_async(|x: i32| async move {
                Ok::<_, &str>((x % 2 == 0).then_some(x * 10))
            })
        },
        vec![Ok(20), Err("e")],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_take_while (interleaved Ok/Err)",
        || iter(vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)]).try_take_while(|x: &i32| *x < 3),
        vec![Ok(1), Ok(2), Err("e")],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_skip_while (interleaved Ok/Err)",
        || iter(vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)]).try_skip_while(|x: &i32| *x < 3),
        vec![Err("e"), Ok(3), Ok(4)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_take_while_async (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)]).try_take_while_async(|x: &i32| {
                let keep = *x < 3;
                async move { Ok::<bool, &str>(keep) }
            })
        },
        vec![Ok(1), Ok(2), Err("e")],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_skip_while_async (interleaved Ok/Err)",
        || {
            iter(vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)]).try_skip_while_async(|x: &i32| {
                let skip = *x < 3;
                async move { Ok::<bool, &str>(skip) }
            })
        },
        vec![Err("e"), Ok(3), Ok(4)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_buffered(2) (interleaved Ok/Err)",
        || {
            iter(vec![
                Ok(ready(Ok::<i32, &str>(1))),
                Err("e"),
                Ok(ready(Ok(3))),
            ])
            .try_buffered(2)
        },
        vec![Ok(1), Err("e"), Ok(3)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_buffered_unordered(3) (interleaved Ok/Err)",
        || {
            iter(vec![
                Ok(ready(Ok::<i32, &str>(1))),
                Err("e"),
                Ok(ready(Ok(3))),
            ])
            .try_buffered_unordered(3)
        },
        vec![Ok(1), Err("e"), Ok(3)],
        Order::Sorted,
    )
    .await;
    assert_conforms(
        "try_flatten_buffered(2)",
        || {
            iter(vec![
                Ok(iter(vec![Ok(1), Err("e")])),
                Err("outer"),
                Ok(iter(vec![Ok(3)])),
            ])
            .try_flatten_buffered(2)
        },
        vec![Ok(1), Ok(3), Err("e"), Err("outer")],
        Order::Sorted,
    )
    .await;
    assert_conforms(
        "try_unfold (finite)",
        || {
            try_unfold(0i32, |n| async move {
                Ok::<_, &str>((n < 5).then_some((n, n + 1)))
            })
        },
        vec![Ok(0), Ok(1), Ok(2), Ok(3), Ok(4)],
        Order::Exact,
    )
    .await;
    assert_conforms(
        "try_flatten (outer + inner Err)",
        || {
            iter(vec![
                Ok(iter(vec![Ok(1), Err("e")])),
                Err("outer"),
                Ok(iter(vec![Ok(3)])),
            ])
            .try_flatten()
        },
        vec![Ok(1), Err("e"), Err("outer"), Ok(3)],
        Order::Exact,
    )
    .await;

    // --- empty source: a distinct code path, and the class that caught the
    //     Cycle infinite-restart bug. `iter(0..0)`/empty vecs are real empty
    //     sources, not "non-empty where the predicate always fails". ---
    assert_conforms(
        "empty map",
        || iter(0..0).map(|x| x * 2),
        Vec::<i32>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty then_buffered(2)",
        || iter(0..0).then_buffered(2, |x| async move { x }),
        Vec::<i32>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty flat_map_buffered(2)",
        || iter(0..0).flat_map_buffered(2, |x| iter(vec![x])),
        Vec::<i32>::new(),
        Order::Sorted,
    )
    .await;
    assert_conforms(
        "empty and_then_buffered(2)",
        || {
            iter(Vec::<Result<i32, &str>>::new())
                .and_then_buffered(2, |x| async move { Ok::<_, &str>(x) })
        },
        Vec::<Result<i32, &str>>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty take_while_async",
        || iter(0..0).take_while_async(|_: &i32| async move { true }),
        Vec::<i32>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty try_unfold",
        || {
            try_unfold(
                0i32,
                |_| async move { Ok::<Option<(i32, i32)>, &str>(None) },
            )
        },
        Vec::<Result<i32, &str>>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty try_flatten_buffered(2)",
        || {
            iter(Vec::<
                Result<futures_pipelines::Iter<std::vec::IntoIter<Result<i32, &str>>>, &str>,
            >::new())
            .try_flatten_buffered(2)
        },
        Vec::<Result<i32, &str>>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty scan_async",
        || iter(0..0).scan_async(0i32, |_, x| async move { Some(x) }),
        Vec::<i32>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty merge",
        || iter(0..0).merge(iter(0..0)),
        Vec::<i32>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty unfold",
        || unfold(0i32, |_| async move { Option::<(i32, i32)>::None }),
        Vec::<i32>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty chunks(2)",
        || iter(0..0).chunks(2),
        Vec::<Vec<i32>>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "empty zip",
        || iter(0..0).zip(iter(1..=3)),
        Vec::<(i32, i32)>::new(),
        Order::Exact,
    )
    .await;
    assert_conforms(
        "cycle of empty source",
        || iter(0..0).cycle(),
        Vec::<i32>::new(),
        Order::Exact,
    )
    .await;
}
