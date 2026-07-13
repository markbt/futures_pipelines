# futures_pipelines

A replacement for `futures::Stream` that solves the *subexecutor problem*.

## The problem

A stream chain like this stalls:

```rust
source
    .buffered(N)          // runs N futures concurrently
    .then(slow_fn)        // processes one item at a time
```

While `then` is waiting for `slow_fn` to complete, it does not poll the
upstream `buffered` stage. So `buffered`'s internal futures sit idle —
even though they could be making progress — until `then` is ready for the
next item.

The root cause is that `Stream::poll_next` conflates two duties: driving
internal futures and delivering items. A combinator that has nothing to
yield simply returns `Poll::Pending` without advancing anything inside it.

This is described in detail in [Barbara's story (Rust async working group)](https://rust-lang.github.io/wg-async/vision/submitted_stories/status_quo/barbara_battles_buffered_streams.html).

## The solution

`futures_pipelines` introduces a `Pipeline` trait that splits those two
duties across two methods:

```rust
pub trait Pipeline {
    type Item;

    /// Drive all internal futures. Returns Ready(()) only when the pipeline
    /// is fully exhausted (source done AND all in-flight futures settled).
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()>;

    /// Return one already-computed item, or None. Never drives futures.
    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item>;
}
```

Every combinator that holds buffered futures calls `inner.poll()` at the
start of its own `poll()`, unconditionally. This means inner stages always
make progress regardless of what the outer stage is doing.

## Example

```rust
use futures_pipelines::{iter, PipelineExt};
use std::time::Duration;

iter(1u64..=8)
    .then_buffered(3, |v| async move {
        tokio::time::sleep(Duration::from_millis(20 * v)).await;
        v
    })
    .then(|v| async move {
        tokio::time::sleep(Duration::from_millis(100 * v)).await;
        v
    })
    .drain()
    .await;
```

In this chain, `then_buffered` keeps up to 3 futures running concurrently.
With `futures::Stream`, those futures would stall while `then` is working.
With `Pipeline`, `then_buffered` continues to make progress.

## Benchmark

`benches/subexecutor.rs` (run with `cargo bench`) measures the identical
workload — a buffered producer (concurrency 4, each future sleeps 8 ms) feeding
a slow sequential `then` consumer (each item sleeps 2 ms) — as a `Pipeline` and
as the equivalent `futures::Stream`, over a range of item counts N. Because the
stream never polls the buffered stage while `then` is awaiting, later producer
futures cannot start until the consumer frees a slot, so their latency
serializes behind the consumer; the pipeline keeps the producer's slots full
throughout, overlapping the two. Representative wall-clock (your numbers will
vary):

| N | pipeline | stream | speedup |
|--:|---------:|-------:|--------:|
|  8 |  33.7 ms |  42.8 ms | 1.27× |
| 16 |  58.3 ms |  85.6 ms | 1.47× |
| 32 | 107.5 ms | 171.1 ms | 1.60× |

The gap widens with N, and with the producer's latency relative to the
consumer's. (The win is a wall-clock one only when the buffer is smaller than N:
with `buffer >= N` all producer timers start on the first poll and complete in
the background regardless, so the stall shows up only as per-item delivery
lateness — see `tests/stream.rs` — not extra total time.)

## Status

Feature-complete and extensively tested (`cargo test --all-features`); not yet
published to crates.io. The `Pipeline` / `TryPipeline` traits, the full
`PipelineExt` / `TryPipelineExt` combinator sets, the `futures::Stream` bridges,
and the tokio extensions are all implemented. Minimum supported Rust version:
1.76.

- **Sources:** `iter` (sync), `unfold` (async generator); see also `from_stream`,
  `try_unfold`, and the tokio sources (`interval`, `from_receiver`) below.
- **Sync adaptors:** `map`, `filter`, `filter_map`, `enumerate`, `inspect`,
  `take`, `skip`, `take_while`, `skip_while`, `scan`, `fuse`, `chain`,
  `zip`, `take_until`, `peekable`, `chunks`, `flat_map`, `flatten`.
- **Concurrent (subexecutor) adaptors:** `then`, `then_buffered`,
  `then_buffered_unordered`, `buffered`, `buffered_unordered`,
  `flat_map_buffered`, `flatten_buffered`, `merge` (`merge_all` for many).
- **Async predicate/mapping adaptors** (sequential): `filter_async`,
  `filter_map_async`, `take_while_async`, `skip_while_async`, `scan_async`.
- **Terminals:** `drain`, `collect`, `fold`, `fold_async`, `count`,
  `for_each`, `for_each_async`, `for_each_concurrent`, `any`, `all`,
  `find`, `find_map`, `position`, `last`, `nth`, `unzip`,
  `min`/`max` (and `_by`/`_by_key`), `concat`, `partition`. `collect` /
  `unzip` are generic over any `Default + Extend` collection (e.g. `String`,
  `HashMap`), not just `Vec`.
- **Manual consumption:** `next` pulls one item at a time (the `StreamExt::next`
  analogue).
- **Type erasure & control flow:** `boxed`/`boxed_local`,
  `left_pipeline`/`right_pipeline` (via `Either`), `cycle`.
- **`futures::Stream` bridges:** `into_stream`/`from_stream`.
- **Fallible (`TryPipeline`):** source `try_unfold`; adaptors `map_ok`, `map_err`,
  `err_into`, `inspect_ok`, `inspect_err`, `try_filter`, `try_filter_map`,
  `try_filter_async`, `try_filter_map_async`, `try_take_while`,
  `try_take_while_async`, `try_skip_while`, `try_skip_while_async`, `and_then`,
  `or_else`, `and_then_buffered`, `and_then_buffered_unordered`, `try_buffered`,
  `try_buffered_unordered`, `try_flatten`, `try_flatten_buffered`, `try_next`;
  terminals `try_fold`, `try_fold_async`, `try_for_each`,
  `try_for_each_concurrent`, `try_collect`, `try_concat`.
- **tokio extensions** (`tokio` feature, under `futures_pipelines::tokio`):
  adaptors `timeout`, `chunks_timeout`, `throttle`; sources `interval`,
  `from_receiver`; the `into_stream_spawned`/`from_stream_spawned` bridges.

Every combinator type implements `Debug`, and the synchronous adaptors implement
`Clone` (which is what lets `cycle` repeat an adapted chain). Combinators taking a
concurrency `buffer` panic if it is `0`.

## Fallible pipelines

A pipeline whose item is a `Result<T, E>` is a `TryPipeline`, and
`TryPipelineExt` adds the `try_*` combinators — the analogue of
`futures::TryStreamExt`. In this design an error is just an ordinary `Err` item
travelling the `next()` channel, so the `poll`/`next` split needs no changes:

- **Adaptors are error-transparent.** `map_ok`, `and_then`, `try_filter`, etc.
  pass `Err` items through unchanged, keep processing later items, and never
  cancel sibling in-flight futures. An `and_then_buffered` whose Nth future
  errors still delivers the others.
- **Terminals short-circuit.** `try_fold`, `try_collect`, `try_for_each`, and
  `try_for_each_concurrent` stop at the first `Err` and return it, dropping the
  rest.

The `Stream`/`TryStream` bridges come for free: a `TryPipeline`'s
`into_stream()` already *is* a `futures::TryStream`, and `from_stream()` of a
`Stream<Item = Result<T, E>>` already *is* a `TryPipeline` — no fallible-specific
bridge code.

## tokio extensions

With the `tokio` feature, `futures_pipelines::tokio` adds runtime-dependent
combinators via the `PipelineTokioExt` trait and a few free functions:

- **`timeout(dur)`** — yields `Err(Elapsed)` for any gap longer than `dur`, then
  continues. The result is a `TryPipeline<Error = Elapsed>` (`Elapsed` is a
  crate-owned, runtime-agnostic type), so it composes with the `try_*` layer.
- **`chunks_timeout(max, dur)`** — batches into `Vec`s of up to `max`, flushing a
  partial batch after `dur` of inactivity.
- **`throttle(dur)`** — enforces a minimum delay between items.
- **`interval(period)`** / **`from_receiver(rx)`** — sources over a tokio timer
  and an `mpsc::Receiver`.
- **`into_stream_spawned` / `from_stream_spawned`** — the spawned `futures::Stream`
  bridges (drive the pipeline on its own task).

`watch`/`broadcast` sources are intentionally not provided (to avoid a
`tokio-stream` dependency); bridge them yourself with
`from_stream(tokio_stream::wrappers::WatchStream::new(rx))`. A future async-std
layer would mirror this as `futures_pipelines::async_std`.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or
  <http://opensource.org/licenses/MIT>)

at your option.

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
