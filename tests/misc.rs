use futures_pipelines::{iter, Pipeline, PipelineExt};
use std::pin::Pin;
use std::rc::Rc;
use tokio::time::Duration;

// --- boxed ---

#[tokio::test(start_paused = true)]
async fn boxed_preserves_items() {
    let result = iter(1..=5).map(|x| x * 2).boxed().collect::<Vec<_>>().await;
    assert_eq!(result, vec![2, 4, 6, 8, 10]);
}

#[tokio::test(start_paused = true)]
async fn boxed_empty_source() {
    let result = iter([] as [i32; 0])
        .map(|x| x * 2)
        .boxed()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

fn make_pipeline(double: bool) -> Pin<Box<dyn Pipeline<Item = i32>>> {
    if double {
        iter(1..=3).map(|x| x * 2).boxed()
    } else {
        iter(1..=3).filter(|x| *x != 2).boxed()
    }
}

#[tokio::test(start_paused = true)]
async fn boxed_allows_runtime_branching_between_chains() {
    assert_eq!(make_pipeline(true).collect::<Vec<_>>().await, vec![2, 4, 6]);
    assert_eq!(make_pipeline(false).collect::<Vec<_>>().await, vec![1, 3]);
}

// --- boxed_local ---

// Rc is not Send, so this pipeline could never be `.boxed()` — only
// `.boxed_local()` accepts it.
#[tokio::test(start_paused = true)]
async fn boxed_local_supports_non_send_pipelines() {
    let result = iter([1, 2, 3])
        .map(Rc::new)
        .boxed_local()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Rc::new(1), Rc::new(2), Rc::new(3)]);
}

#[tokio::test(start_paused = true)]
async fn boxed_local_empty_source() {
    let result = iter([] as [i32; 0])
        .map(Rc::new)
        .boxed_local()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Rc<i32>>::new());
}

// --- cycle ---

#[tokio::test(start_paused = true)]
async fn cycle_repeats_source_indefinitely() {
    let result = iter(1..=3).cycle().take(7).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3, 1, 2, 3, 1]);
}

#[tokio::test(start_paused = true)]
async fn cycle_empty_source_yields_nothing() {
    let result = iter([] as [i32; 0]).cycle().collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn cycle_exact_multiple_of_source_length() {
    let result = iter(1..=2).cycle().take(6).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 1, 2, 1, 2]);
}

// A cycled pipeline must still uphold the subexecutor invariant for whatever
// is layered on top of it: restarting a repetition happens inline within
// poll(), so a downstream async stage should never stall waiting for it.
#[tokio::test(start_paused = true)]
async fn cycle_feeds_downstream_async_stage_without_stalling() {
    let result = iter(1u64..=2)
        .cycle()
        .take(4)
        .then_buffered(4, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        })
        .collect::<Vec<_>>()
        .await;
    let mut sorted = result;
    sorted.sort_unstable();
    assert_eq!(sorted, vec![1, 1, 2, 2]);
}
