# futures_pipelines — development guide

## Project purpose

`futures_pipelines` is a proposed replacement for `futures::Stream` that solves the
*subexecutor problem*: the inability of buffered combinators (e.g. `buffered`,
`flat_map`) to make progress while a downstream sequential combinator is waiting for
its current future to complete. The root cause is that `Stream::poll_next` conflates
driving internal futures with delivering items, so a combinator that has nothing to
yield simply returns `Poll::Pending` without advancing anything inside it.

The fix is to split those two roles across two methods on a new `Pipeline` trait.

## Core design: the `Pipeline` trait

```rust
pub trait Pipeline {
    type Item;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()>;
    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item>;
}
```

| Method | Role |
|--------|------|
| `poll` | Drive all internal futures. Returns `Ready(())` only when the pipeline is **fully exhausted** (source done AND all in-flight futures settled). |
| `next` | Return one already-computed item, or `None`. Never drives futures. |

### Calling convention

The caller (e.g. `Drain`) always calls `poll` once per turn, then drains all
available items via `next` in a loop until `None`.

### The invariant every combinator must uphold

> **`poll()` must call `inner.poll(cx)` unconditionally, before any other
> logic, and must not return `Poll::Ready(())` while any internal futures or
> buffered results remain — even if the upstream source is exhausted.**

This is the invariant that solves the subexecutor problem. Violating it means
inner stages stall while the outer stage is waiting, which is exactly the bug
that motivated this design.

### `wake_by_ref` protocol

- `next()` must call `cx.waker().wake_by_ref()` whenever it returns `Some`.
  This schedules a re-poll so the caller can collect the next item.
- Source stages (`Iter`) call `wake_by_ref()` in `next()` when the underlying
  iterator runs out, transitioning the pipeline to the exhausted state.

## Implementing a new combinator

### Simple combinators (no subexecutor)

`map`, `filter`, `filter_map`, `take`, `enumerate`, etc. hold no futures
themselves; they just transform items from the inner pipeline.

```rust
#[pin_project]
pub struct Map<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P: Pipeline, B, F: FnMut(P::Item) -> B> Pipeline for Map<P, F> {
    type Item = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)   // delegate directly
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<B> {
        let this = self.project();
        let item = this.inner.next(cx)?;
        // wake_by_ref() not needed here; the inner already did it
        Some((this.func)(item))
    }
}
```

Note: `next()` does not need to call `wake_by_ref()` when it wraps an inner
`next()` that already did so. Only leaf sources and buffering combinators need
to call it themselves.

### Subexecutor combinators (hold in-flight futures)

`then_buffered`, future `flat_map`, `zip` (when both sides are async), etc.
hold futures that must be driven even when the downstream is not consuming.

Template:

```rust
#[pin_project]
pub struct MyBuffered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    // pinned field for in-flight futures (e.g. FuturesOrdered, or Option<Fut>)
    #[pin]
    curr: ...,
    // non-pinned field for ready results
    next: VecDeque<Fut::Output>,
    buffer: usize,
}

impl<...> Pipeline for MyBuffered<...> {
    type Item = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        // 1. ALWAYS drive the inner pipeline first.
        let inner_poll = this.inner.as_mut().poll(cx);

        // 2. Fill in-flight slots from the inner pipeline.
        while /* slots available */ {
            if let Some(item) = this.inner.as_mut().next(cx) {
                this.curr.push(/* fut from item */);
            } else {
                break;
            }
        }

        // 3. Drive in-flight futures, collect ready results.
        /* poll curr, push to next */

        // 4. Return Pending if EITHER buffered results OR in-flight futures
        //    remain. Only propagate inner_poll (which may be Ready) when
        //    both are empty.
        if this.next.len() > 0 || /* curr non-empty */ {
            Poll::Pending
        } else {
            inner_poll
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let item = this.next.pop_front();
        if item.is_some() {
            cx.waker().wake_by_ref();
        }
        item
    }
}
```

**Common mistake**: returning `inner_poll` (which may be `Ready(())`) when
`curr` still has pending futures. Always check `curr.len() > 0` before
propagating `Ready`. See `ThenBuffered` for the reference implementation.

**Common mistake**: calling `cx.waker().wake_by_ref()` from `poll()` just
because buffered results are non-empty. Only `next()` should wake, and only
when it returns `Some` (see the `wake_by_ref` protocol above). A downstream
sequential stage (e.g. `Then`) may leave buffered results undrained for a
while by design — waking unconditionally from `poll()` in that case makes
the task perpetually runnable, which starves `start_paused = true` tests of
any clock advancement (looks like a hang, but is actually a tight busy-loop).
`ThenBuffered::poll()` never calls `wake_by_ref()`; follow that pattern.

### Providing `size_hint`

`Pipeline` has a defaulted `size_hint(&self) -> (usize, Option<usize>)` with the
same contract as `Iterator`/`Stream`: a `(lower, upper)` estimate of the items
`next()` will *still* yield, **including** items already buffered inside the
combinator but not yet delivered. The default `(0, None)` is always correct, so
overriding is optional and never affects correctness — only optimizations like
`collect`/`unzip`'s pre-allocation.

- It takes `&self`, so read fields directly (no pin projection needed).
- Pass-through combinators delegate: `self.inner.size_hint()`.
- Filter-like combinators drop the lower bound: `(0, self.inner.size_hint().1)`.
- Buffering combinators add their in-flight + ready counts to *both* bounds
  (see `ThenBuffered`) — those items are still pending delivery.
- Mirror the standard library's arithmetic for `take`/`skip`/`chain`/`zip`/
  `chunks`/`cycle` rather than reinventing it.

The invariant `lower <= actual <= upper` is checked for every combinator in the
table by `tests/conformance.rs` (`assert_size_hint`); exact-value cases live in
`tests/size_hint.rs`.

## Implementing a fallible combinator (`TryPipeline`)

A pipeline whose `Item` is `Result<T, E>` is a `TryPipeline` (`src/try_pipeline.rs`) —
a subtrait blanket-impl'd for every such `Pipeline`, re-exposing `Ok`/`Error`,
exactly like `futures::TryStream`. The `try_*` combinators live on
`TryPipelineExt` (`src/try_ext.rs`). Key facts to keep in mind:

- **An error is just an item.** The `poll`/`next` protocol and the subexecutor
  invariant are unchanged; there is no separate error channel. Do **not** add
  error handling to `poll` — an `Err` rides `next()` like any other item.
- **Adaptors are error-transparent; terminals short-circuit.** This is the
  TryStream convention. `map_ok`/`and_then`/`try_filter`/`try_flatten`/… pass
  `Err` through, keep going, and never cancel sibling in-flight futures. Only
  `try_fold`/`try_collect`/`try_for_each`/`try_for_each_concurrent` stop at the
  first `Err` (see `TryFold`: it early-`return`s `Ready(Err)` like `Any`, on
  either a stream `Err` or an accumulator `Err`).
- **Buffered `and_then` must keep `Err` in source position.** In
  `AndThenBuffered`/`AndThenBufferedUnordered`, route a passed-through `Err`
  into the same `FuturesOrdered`/`FuturesUnordered` as a
  `std::future::ready(Err(e))`, typed via `futures_util::future::Either<Fut,
  Ready<..>>` — do **not** push it straight onto the `next` queue, or it jumps
  ahead of `Ok` results still computing. The *sequential* `AndThen` has only one
  slot, so it may buffer `Err` directly.
- **Most try-adaptors mirror an existing template** with `Ok`/`Err` matching:
  simple ones (`MapOk`, `TryFilter`) follow `Map`/`Filter`; async ones
  (`AndThen`, `AndThenBuffered`) follow `Then`/`ThenBuffered`. `try_for_each`/
  `try_collect` are `impl Future` wrappers over `TryFold`;
  `try_for_each_concurrent` composes `and_then_buffered_unordered` with
  `try_for_each`.
- **`size_hint`.** Transparent count-preserving adaptors (`map_ok`, `and_then`,
  …) delegate exactly like their infallible analogs — the tentative "lower
  collapses to 0" note does *not* apply, because every input still yields one
  output. Only `try_filter`/`try_filter_map` drop the lower bound.
- **The bridges are free.** `into_stream()` on a `TryPipeline` already *is* a
  `futures::TryStream`; `from_stream()` of a `Stream<Item = Result<..>>` already
  *is* a `TryPipeline`. No new bridge code — just tests
  (`tests/kitchen_sink.rs`).
- **Async filters** (`try_filter_async`, `try_filter_map_async`) are the crate's
  only async *filter* primitives (base `Pipeline` has none). Both are sequential
  (one predicate/mapping future at a time, source order preserved), matching
  `futures::TryStreamExt`. Two design points worth remembering:
  `try_filter_async`'s predicate takes `&Ok` but its future may **not** borrow it
  (the future type is independent of the borrow — read synchronously, move what
  you need in), and it holds the item under test in a `pending: Option<P::Item>`
  slot while the predicate runs. `try_filter_map_async` stores its one buffered
  output as the raw `Option<Fut::Output>` (`Fut::Output = Result<Option<U>, E>`)
  and decodes `Ok(Some)`/`Err` in `next()` — `Ok(None)` is dropped in `poll` and
  never buffered.
- **While-adaptors** (`try_take_while`/`try_skip_while` + their `_async`) mirror
  the base `take_while`/`skip_while` (+ `_async`) with `try_filter`'s `Ok`/`Err`
  match: stream `Err` is transparent (passes through, doesn't affect the
  boundary); the async versions' predicate returns `Result<bool, E>` and a
  predicate `Err` is yielded and then terminates (take) / stops skipping (skip).
- **`try_buffered`/`try_buffered_unordered`** are **type aliases** over
  `AndThenBuffered`/`AndThenBufferedUnordered` with an identity fn (the
  `Buffered` pattern), for a `TryPipeline` whose `Ok` is already a fallible
  future — zero new poll logic. **`try_flatten_buffered`** is a *composition*:
  `self.map(arm).flatten_buffered(n)` where `arm` maps `Ok(inner)` → the inner
  and `Err(e)` → `iter(once(Err(e)))` via `Either` (the `merge_all` trick),
  returning `impl Pipeline` (the sequential `try_flatten` stays a named struct).
- **`try_unfold`** mirrors `unfold` (impl-param `Item`, state-in-`next`) with
  `Fut::Output = Result<Option<(Item, S)>, E>`: `Ok(Some)` yields, `Ok(None)`
  ends, `Err` is buffered + yielded then ends. **`try_concat`** is a `try_fold`
  terminal (String-only, like `concat`).

Testing: per-combinator `tests/try_*.rs` follow the same four categories, plus
**error transparency** (an `Err` mid-stream is passed through and later items
still arrive) and **short-circuit** (terminals stop at the first `Err`; assert
later items are *not* processed). `tests/conformance.rs` drives the transparent
adaptors over interleaved `Ok`/`Err` sources (`Result<T,E>: Ord+Clone+Debug`, so
the harness works unchanged).

## Testing conventions

All tests use `#[tokio::test(start_paused = true)]`. Tokio's paused-time mode
advances simulated time to the next timer expiry without real wall-clock delays,
making timing-sensitive tests fast and deterministic.

### Three categories to cover per combinator

| Category | What to assert |
|----------|---------------|
| **Completeness** | All items are delivered. Use a counter or collected vec. |
| **Ordering** | Items arrive in source order. Collect into a `Vec` and compare. |
| **Timeliness** | For subexecutor combinators: inner futures complete at their scheduled time. Measure `t0.elapsed().saturating_sub(dur)` using `tokio::time::Instant`. Assert `max_late == Duration::ZERO`. |
| **Empty source** | Result is empty (or `None`) and, crucially, the pipeline actually *terminates*. Use a real `iter([])`/`iter(0..0)`, not just "a non-empty source where the predicate always fails" — those are semantically similar but exercise a different code path. |

**Why empty source is its own category**: `Iter::poll()` returns `Pending` until `next()` is actually called and proves the underlying iterator is exhausted — an empty source still requires one `next()` round-trip before `poll()` reports `Ready`. Combinators that restart or re-create inner state on exhaustion (see `Cycle`) can misjudge "did this repetition ever produce anything" and loop forever on an empty source even though they behave correctly on non-empty ones. Always write a dedicated empty-source test per combinator, and run it in isolation with a hard kill timeout the first time (`timeout -s KILL 5 cargo test <name> -- --exact`) rather than trusting the full suite's own timeout — a busy-loop can consume CPU indefinitely instead of failing fast.

### Stream comparison tests

Each subexecutor combinator should have a parallel `stream_tests` test using
the `futures` crate equivalent. That test must assert that streams **do** exhibit
significant lateness (e.g. `max_late >= Duration::from_millis(50)`), documenting
that the problem exists in streams and is solved by pipelines.

### Cross-combinator integration and property-based tests

The per-combinator tests above (one file per combinator, four categories)
catch bugs *within* a single combinator's `poll`/`next` implementation, but
several real bugs (`Cycle`'s empty-source infinite-restart loop; `Zip`,
`FlatMapBuffered`, `Peekable`, `Chunks`, and `FlatMap` all busy-looping
behind a slow downstream `.then()`) only manifested when multiple
combinators were composed — none of them was buggy in isolation.
`tests/kitchen_sink.rs` and `tests/property_chains.rs` exist specifically
to cover that composition surface; `tests/conformance.rs` adds a
complementary layer that mechanically checks the single-combinator protocol
contract across a table of combinators.

- `tests/conformance.rs`: a generic protocol-conformance harness. One
  `drive()` loop runs a *table* of combinators and asserts the two
  structural invariants the type system can't: no premature completion
  (`poll()` never returns `Ready(())` in a turn whose `next()` drain still
  yields an item — the invariant `settle`'s `has_pending` argument encodes),
  and termination within a poll-count cap (a spurious self-wake trips it,
  the generalized form of `collect_bounded`). Each combinator is driven both
  in isolation and behind a slow `.then()` (a paused sleep) — the exact
  composition that surfaced the historical busy-loops. Asserts only
  termination and the delivered item-set (sorted for unordered combinators),
  never timing. Self-contained: uses `#[tokio::test(start_paused = true)]`,
  not `common/mod.rs`. The harness itself is validated by mutation testing:
  a spurious `wake_by_ref()` in a `poll()` and a premature `Ready(())` are
  each caught by the respective assertion. Adding a combinator to the table
  is one entry; it then inherits both invariant checks.
- `tests/kitchen_sink.rs`: hand-designed, realistic multi-stage chains —
  a sync-only chain checked against a plain `Iterator` reference; a stack
  of three different subexecutor combinators (`then_buffered` +
  `flat_map_buffered` + `then_buffered_unordered`) behind a slow sequential
  terminal, asserting the timeliness invariant holds *transitively* across
  composition, not just at a single stage; a full stream-bridge round trip
  (`into_stream`/`from_stream` and their `tokio::*_spawned` counterparts,
  chained through both directions at once to prove they stay decoupled
  from consumption speed as one stage in a longer chain, not just the
  single-hop case `tests/tokio_spawned.rs` covers); and `Either`/`boxed`
  erasing two genuinely different multi-stage chains, not just single
  combinators.
- `tests/property_chains.rs`: quickcheck-generated `Vec<i32>` inputs and
  small generated parameters (buffer sizes clamped to `1..=8` — `0` now
  panics at construction via an `assert!(buffer > 0)`, so it's excluded from
  the generated range rather than tested here) driven through a
  curated set of representative chain *shapes* (not randomly generated
  chain structure — see below), checked against a plain `Iterator`-based
  reference model (order-preserving chains) or a sorted-vec comparison
  (unordered chains like `then_buffered_unordered`). Includes a property
  biased toward empty/near-empty inputs — the generalized, combinatorial
  form of "empty source is a distinct code path" above, and the shape that
  actually caught the `Cycle` bug — and a property that wraps every
  generated case in a poll-count cap, fuzzing over the buffer/input-size
  *combinations* that produce busy-loops instead of relying on one
  hand-picked combination the way each of the historical bugs was found.
- Both files share `tests/common/mod.rs` (the directory form, not
  `tests/common.rs` — that form would be auto-registered as its own test
  binary) for `collect`/`collect_bounded`, plus a `run_paused` helper in
  `property_chains.rs`: `#[quickcheck]`'s generated test functions can't be
  `async fn` and can't compose with `#[tokio::test(start_paused = true)]`,
  so each generated case instead builds its own `current_thread` runtime
  with `.enable_time()` and calls `tokio::time::pause()` as the first line
  inside `block_on` (pausing must happen from within a runtime context).
  The 19 per-combinator files keep their own local copies of
  `collect`/`collect_bounded` — migrating them to the shared module isn't
  worth the churn.
- Deliberately does **not** property-test real timing/lateness
  (`Duration`) assertions — reasoning about a timing test's premise is
  error-prone even for one hand-picked case (this bit the `from_stream`/
  `into_stream` work twice — see that commit history), and auto-generating
  many timing scenarios multiplies that risk for little benefit over the
  paused-time correctness properties (termination, ordering, completeness)
  that *are* property-tested.
- Deliberately does **not** implement a generic "random chain of arbitrary
  combinators" DSL. Every historical composition bug was found by
  reasoning about a *specific* interaction pattern (a slow sequential
  consumer behind a buffering producer; restart-on-exhaustion logic
  misjudging an empty repetition), not by random structural composition —
  a curated set of chains fuzzed on input/parameter *data* targets that
  same bug class at far lower implementation cost.
- `quickcheck` is a dev-dependency only — never promote it to
  `[dependencies]`.

### Feature-gated code

`tokio` is both a real optional dependency (behind the `tokio` feature, for the
whole `src/tokio/` module — see the tokio-extensions note below) and a
dev-dependency (unconditionally, for our own `#[tokio::test]` suite) — those are
independent; the dev-dependency doesn't enable the feature. Always run `cargo
test --all-features` before trusting a green run, not just plain `cargo test` —
the latter silently skips feature-gated test targets (see `required-features` in
`Cargo.toml`) entirely rather than failing. Also run `cargo build` (default,
no features) to confirm nothing tokio leaks out of the gate.

### Timeliness test setup

To reliably trigger the subexecutor scenario: set `buffer >= item_count` so the
source is exhausted on the first poll, and use staggered sleep durations so that
after the first item is consumed there are still pending futures in `curr`.

## Commit style

Short imperative subject line naming the combinator or concept:

```
add map combinator
add filter and filter_map combinators
fix ThenBuffered premature completion
```

## Planned combinators

Full roadmap: `~/.claude/plans/ok-great-i-committed-elegant-quasar.md` (12 sessions,
tiered by difficulty, with per-method API notes). Update the status below as each
session completes.

### Done (Sessions 1-12 — roadmap complete)

`map`, `filter`, `filter_map`, `enumerate`, `inspect`, `take`, `skip`, `count`,
`collect`, `fold`, `for_each`, `any`, `all`, `find`, `find_map`, `position`, `last`,
`nth`, `take_while`, `skip_while`, `scan`, `fuse`, `chain`, `zip`, `take_until`,
`peekable`, `chunks`, `unzip`, `min`/`max` (+ `_by`/`_by_key`),
`concat`, `partition`, `then_buffered_unordered`, `flat_map` (sync), `flatten`,
`flatten_buffered`, `flat_map_buffered`, `for_each_async`, `for_each_concurrent`,
`fold_async`, `boxed`, `cycle`

### Post-roadmap extensions (see `either`/`Send`/stream-bridge discussion)

Not part of the original 12-session roadmap; tracked here as they land.

**Done**: `left_pipeline`/`right_pipeline` (via the `either` crate's `Either`,
re-exported as `futures_pipelines::Either`); `boxed()` is now genuinely
`Send`-bounded, with `boxed_local()` added for the non-`Send` case (a
`tests/send_bounds.rs` compile-time guard checks `Send` propagates through
`boxed()` and a representative combinator chain); `into_stream()`/
`from_stream()` baseline bridges to/from `futures::Stream` (see
`src/into_stream.rs` and `src/from_stream.rs` for exactly what each bridge
does and doesn't protect against — `into_stream()` preserves pipeline
correctness only as long as the resulting `Stream` keeps getting polled
promptly; `from_stream()` can't undo staleness caused by a lazy combinator
already buried inside the wrapped stream chain, only staleness that would
come from *outside* it); `tokio::PipelineTokioExt::into_stream_spawned()`/
`tokio::from_stream_spawned()` (behind the `tokio` feature — see
`src/tokio/spawned.rs`). Spawning genuinely fixes the "something downstream
of the bridge doesn't poll promptly" case (`into_stream`'s gap), and it
makes the source get drained on its own schedule independent of whenever
the returned pipeline gets polled at all (`from_stream`'s gap) — but it
does *not* fix staleness baked inside the wrapped stream chain itself
(confirmed by testing: a spawned task calling `.next().await` on a broken
stream is just another prompt consumer, and prompt consumption was never
what was missing in that case). Don't conflate the two — see
`tests/tokio_spawned.rs` for both correctly-scoped demonstrations.

**Done**: the **`TryPipeline`/`TryPipelineExt`** layer (analogous to
`futures::TryStream`) — source `try_unfold`; adaptors `map_ok`, `map_err`,
`err_into`, `inspect_ok`, `inspect_err`, `try_filter`, `try_filter_map`,
`try_filter_async`, `try_filter_map_async`, `try_take_while`,
`try_take_while_async`, `try_skip_while`, `try_skip_while_async`, `and_then`,
`or_else`, `and_then_buffered`, `and_then_buffered_unordered`, `try_buffered`,
`try_buffered_unordered`, `try_flatten`, `try_flatten_buffered`, `try_next`, and
the terminals `try_fold`, `try_fold_async`, `try_for_each`,
`try_for_each_concurrent`, `try_collect`, `try_concat`. Adaptors are
error-transparent, terminals short-circuit; the `Stream`/`TryStream` bridges are
inherited for free. The try surface now matches `futures::TryStreamExt`. See the
"Implementing a
fallible combinator" section above.

**Done**: `buffered`/`buffered_unordered` — the standalone
buffered-concurrency adaptors for a `Pipeline` whose items are already
`Future`s (the analogue of `futures::StreamExt::buffered`). Implemented as
`Buffered<P>`/`BufferedUnordered<P>` **type aliases** over
`ThenBuffered`/`ThenBufferedUnordered` with an identity `fn(Item) -> Item`
(the `Flatten<P>` pattern) — zero new poll logic; the ext methods delegate to
`then_buffered(_unordered)`.

**Done**: base-`Pipeline` async predicate/mapping adaptors — `filter_async`,
`filter_map_async`, `take_while_async`, `skip_while_async`, `scan_async`. All
sequential subexecutor combinators (one predicate/mapping future at a time,
source order preserved), the infallible analogues of `try_filter_async` etc.
The `&Item`/`&mut St` the closure receives must be read synchronously — the
returned future may not borrow it (its type is independent of the borrow), same
rule as the `try_*` async filters. `filter_async`/`take_while_async`/
`skip_while_async` hold the item under test in a `pending` slot;
`filter_map_async`/`scan_async` store the buffered output as the raw
`Option<Fut::Output>` and `flatten()` it in `next()`.

**Done**: `merge`/`merge_all` (interleave pipelines by readiness) and `unfold`
(async generator source). `merge` follows `Zip`'s drive-both-inners-every-poll
shape but yields from *either* side and delegates `next()` (so it needs no
buffers and no self-wake — the inner that returns `Some` already woke); a `flip`
flag alternates which side `next()` tries first so a fast side can't starve the
other. `merge_all` is a **free-function wrapper over `flatten_buffered`**
(`iter(vec).flatten_buffered(n)`) — homogeneous only; box heterogeneous inputs
or use binary `merge`. `unfold` mirrors the `Iter` source but holds an in-flight
future; two tricks worth remembering: its produced-item type is an **impl-only
generic param** (`Item`, like `FilterMap`'s `B`) so it stays out of the struct
signature, and state is threaded across the poll/next split by buffering the
whole `Some((item, state))` in `next` and having `next()` move the `state` back
into `self.state` before returning the item.

**Done**: the **tokio extensions** under `futures_pipelines::tokio` (`src/tokio/`,
behind the `tokio` feature). All runtime-dependent API lives here behind one
gated module with **plain names** (the module path + feature gate signal the
dependency, so no `tokio_` prefixes) — the `PipelineTokioExt` trait (`timeout`,
`throttle`, `chunks_timeout`, `into_stream_spawned`) plus free fns (`interval`,
`from_receiver`, `from_stream_spawned`). The old crate-root `into_stream_tokio_spawned`/
`from_stream_tokio_spawned` were **migrated** here (renamed, dropping the
`tokio_`). Key points: `timeout` yields a crate-root, runtime-agnostic `Elapsed`
(`src/elapsed.rs`, *not* tokio's) so its output is a `TryPipeline`; the timer
adaptors hold a `#[pin] ::tokio::time::Sleep` and reset it (see `timeout`'s
per-gap deadline, `chunks_timeout`'s batch window, `throttle`'s pacing gate);
inside `src/tokio/` the extern crate is written `::tokio` (leading colon) to
avoid confusion with the module. `watch`/`broadcast` sources are deliberately
omitted to avoid a `tokio-stream` dep (bridge them via `from_stream` yourself).
This is the template a future `futures_pipelines::async_std` module (behind an
`async-std` feature) would mirror. Tests are gated in `tests/tokio_ext.rs`
(`required-features = ["tokio"]`), not `conformance.rs` (which is un-gated).

**Dropped**: `_async_std_spawned` counterparts. `async_std::task::spawn`
runs on async-std's own global thread pool, entirely independent of
whatever Tokio runtime the caller is in — so (a) whatever gets wrapped
can't safely use `tokio::time`/other tokio-runtime-bound resources
internally, since it'd be driven on a non-Tokio thread and panic, and (b)
this whole suite's `#[tokio::test(start_paused = true)]` paused clock can't
verify that spawned task's internal timing at all (async-std's own timers
run on real wall-clock time). Given the friction and no concrete demand,
deliberately deferred rather than shipped with reduced test rigor or
flaky real-wall-clock timing tests. Revisit if there's real demand — the
`futures_pipelines::tokio` module (`src/tokio/`) is the template to follow if so
(a sibling `async_std` module behind an `async-std` feature).
