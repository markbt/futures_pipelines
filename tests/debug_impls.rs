//! Every public pipeline type implements `Debug` (enforced at compile time by
//! `#![warn(missing_debug_implementations)]`). These tests spot-check that the
//! output is actually *useful* — it names the type and surfaces the key config
//! and buffer-occupancy fields, while skipping the closures/futures it can't
//! print (rendered as `..` by `finish_non_exhaustive`).

use futures_pipelines::{iter, PipelineExt};

#[test]
fn source_and_simple_adaptors_are_debug() {
    // Source shows its remaining iterator.
    assert_eq!(format!("{:?}", iter(0..3)), "Iter(Some(0..3))");

    // A pass-through adaptor names itself, shows the inner pipeline, and hides
    // the closure behind `..`.
    let dbg = format!("{:?}", iter(0..3).map(|x| x * 2));
    assert!(
        dbg.starts_with("Map { inner: Iter(Some(0..3)), .. }"),
        "{dbg}"
    );
}

#[test]
fn config_fields_are_surfaced() {
    let dbg = format!("{:?}", iter(0..10).take(4));
    assert!(dbg.contains("Take"), "{dbg}");
    assert!(dbg.contains("remaining: 4"), "{dbg}");

    let dbg = format!("{:?}", iter(0..10).chunks(3));
    assert!(dbg.contains("size: 3"), "{dbg}");
    assert!(dbg.contains("buffered: 0"), "{dbg}");
}

#[test]
fn buffered_combinator_reports_occupancy() {
    // Not driven, so nothing is in flight yet — but the fields are present.
    let p = iter(0..8).then_buffered(3, |v| async move { v });
    let dbg = format!("{p:?}");
    assert!(dbg.contains("ThenBuffered"), "{dbg}");
    assert!(dbg.contains("buffer: 3"), "{dbg}");
    assert!(dbg.contains("in_flight: 0"), "{dbg}");
    assert!(dbg.contains("buffered: 0"), "{dbg}");
}

#[test]
fn debug_survives_a_multi_stage_chain() {
    // The whole point of forwarding Debug: a deep chain is still printable.
    let p = iter(0..3)
        .map(|x| x + 1)
        .filter(|x| x % 2 == 0)
        .then_buffered(2, |v| async move { v })
        .enumerate();
    let dbg = format!("{p:?}");
    assert!(dbg.starts_with("Enumerate"), "{dbg}");
    assert!(dbg.contains("ThenBuffered"), "{dbg}");
    assert!(dbg.contains("Filter"), "{dbg}");
    assert!(dbg.contains("Map"), "{dbg}");
}
