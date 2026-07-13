use futures_pipelines::{unfold, PipelineExt};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn unfold_generates_finite_sequence() {
    let result = unfold(0u32, |n| async move { (n < 5).then_some((n, n + 1)) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![0, 1, 2, 3, 4]);
}

#[tokio::test(start_paused = true)]
async fn unfold_threads_state() {
    // Running sum: state is (next_index, accumulator).
    let result = unfold((1u32, 0u32), |(i, acc)| async move {
        if i > 4 {
            None
        } else {
            let acc = acc + i;
            Some((acc, (i + 1, acc)))
        }
    })
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, vec![1, 3, 6, 10]);
}

#[tokio::test(start_paused = true)]
async fn unfold_future_may_await() {
    let result = unfold(0u32, |n| async move {
        if n < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Some((n * 10, n + 1))
        } else {
            None
        }
    })
    .collect::<Vec<_>>()
    .await;
    assert_eq!(result, vec![0, 10, 20]);
}

#[tokio::test(start_paused = true)]
async fn unfold_infinite_with_take() {
    let result = unfold(0u64, |n| async move { Some((n, n + 1)) })
        .take(4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![0, 1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn unfold_empty() {
    let result = unfold(0u32, |_| async move { Option::<(u32, u32)>::None })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<u32>::new());
}
