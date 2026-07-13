//! `Clone` is forwarded through the sync (non-future-holding) adaptors, so
//! `cycle()` — which requires `Self: Clone` — composes with real chains, not
//! just a bare source. Before this, `iter(..).map(..).cycle()` did not compile.

use futures_pipelines::{iter, PipelineExt};

#[tokio::test]
async fn cycle_composes_with_a_mapped_filtered_chain() {
    // 0,1,2 -> +1 -> 1,2,3 -> keep even -> 2, repeated forever, take 5.
    let out = iter(0..3)
        .map(|x| x + 1)
        .filter(|x| x % 2 == 0)
        .cycle()
        .take(5)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(out, vec![2, 2, 2, 2, 2]);
}

#[tokio::test]
async fn cycle_over_a_multi_adaptor_chain_repeats_in_order() {
    let out = iter(0..3)
        .map(|x| x * 10)
        .enumerate()
        .cycle()
        .take(7)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(
        out,
        vec![(0, 0), (1, 10), (2, 20), (0, 0), (1, 10), (2, 20), (0, 0)]
    );
}

#[tokio::test]
async fn clone_yields_an_independent_pipeline() {
    let base = iter(1..=3).map(|x| x * 2);
    let a = base.clone();
    let b = base;
    // Driving the clone does not affect the original; both produce the full run.
    assert_eq!(a.collect::<Vec<_>>().await, vec![2, 4, 6]);
    assert_eq!(b.collect::<Vec<_>>().await, vec![2, 4, 6]);
}
