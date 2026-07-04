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

## Status

Proof of concept. Currently implemented:

| Combinator | Description |
|------------|-------------|
| `iter(src)` | Source from any `IntoIterator` |
| `.then(f)` | Apply async `f` to each item sequentially |
| `.then_buffered(n, f)` | Apply async `f` to up to `n` items concurrently, preserving order |
| `.drain()` | Drive the pipeline to completion, discarding items |

More combinators are planned (`map`, `filter`, `flat_map`, `collect`, etc.)
to make this a full replacement for `StreamExt`.
