//! The fallible (`TryPipeline`) layer end to end.
//!
//! A source of `Result` items — one of which is an `Err` in the middle —
//! flows through the `try_*` adaptors and two different terminals, to show the
//! two halves of the `futures::TryStream` convention this crate follows:
//!
//! * **Adaptors are error-transparent.** `and_then` / `map_ok` / `inspect_ok`
//!   pass an `Err` straight through and keep processing later items.
//! * **Terminals short-circuit.** `try_collect` stops at the first `Err` and
//!   returns it, so items after the error are never pulled.
//!
//! Watch the `processed …` lines: in the transparent run every `Ok` is
//! processed (including those after the error); in the short-circuit run
//! processing stops at the error.
//!
//! Run with: `cargo run --example fallible`

use std::time::Duration;

use futures_pipelines::{iter, PipelineExt, TryPipeline, TryPipelineExt};
use tokio::time::sleep;

/// A fresh fallible source each call: five records, the third of which fails to
/// parse. `iter` over `Result` items is already a `TryPipeline`.
fn records() -> impl TryPipeline<Ok = i32, Error = String> {
    iter(vec![
        Ok(1),
        Ok(2),
        Err("record 3 is corrupt".to_string()),
        Ok(4),
        Ok(5),
    ])
}

#[tokio::main]
async fn main() {
    // --- Error-transparent adaptors -------------------------------------------
    // `and_then` runs an async step on each Ok; `map_ok` a sync one; both pass
    // the Err through untouched. `collect` (not a try-terminal) drains to the
    // end, so we see every item — including the ones after the error.
    println!("Transparent adaptors + collect (drains everything):");
    let all: Vec<Result<i32, String>> = records()
        .and_then(|n| async move {
            sleep(Duration::from_millis(5)).await; // pretend to do async work
            Ok(n * 10)
        })
        .map_ok(|n| n + 1)
        .inspect_ok(|n| println!("  processed Ok({n})"))
        .collect::<Vec<_>>()
        .await;
    println!("  => {all:?}\n");

    // --- Short-circuiting terminal --------------------------------------------
    // Same adaptors, but `try_collect` stops at the first Err and returns it.
    // Note there is no `processed Ok(41)` / `Ok(51)` line: items after the error
    // are never pulled.
    println!("Same adaptors + try_collect (stops at first Err):");
    let collected: Result<Vec<i32>, String> = records()
        .and_then(|n| async move {
            sleep(Duration::from_millis(5)).await;
            Ok(n * 10)
        })
        .map_ok(|n| n + 1)
        .inspect_ok(|n| println!("  processed Ok({n})"))
        .try_collect::<Vec<_>>()
        .await;
    println!("  => {collected:?}");
}
