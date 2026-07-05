use futures_pipelines::{iter, PipelineExt};
use tokio::time::Duration;

// --- chain ---

#[tokio::test(start_paused = true)]
async fn chain_yields_first_then_second() {
    let result = iter(1..=3).chain(iter(4..=6)).collect().await;
    assert_eq!(result, vec![1, 2, 3, 4, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn chain_empty_first() {
    let result = iter(0..0i32).chain(iter(1..=3)).collect().await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn chain_empty_second() {
    let result = iter(1..=3).chain(iter(0..0i32)).collect().await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn chain_both_empty() {
    let result = iter(0..0i32).chain(iter(0..0i32)).collect().await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn chain_with_async_sources() {
    let result = iter(1u64..=3)
        .then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .chain(iter(4u64..=6).then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        }))
        .collect()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5, 6]);
}

// --- zip ---

#[tokio::test(start_paused = true)]
async fn zip_pairs_items() {
    let result = iter(1..=3).zip(iter(10..=30)).collect().await;
    assert_eq!(result, vec![(1, 10), (2, 11), (3, 12)]);
}

#[tokio::test(start_paused = true)]
async fn zip_stops_at_shorter_first() {
    let result = iter(1..=3).zip(iter(10..=30)).collect().await;
    assert_eq!(result, vec![(1, 10), (2, 11), (3, 12)]);
}

#[tokio::test(start_paused = true)]
async fn zip_stops_at_shorter_second() {
    let result = iter(1..=10).zip(iter([100, 200, 300])).collect().await;
    assert_eq!(result, vec![(1, 100), (2, 200), (3, 300)]);
}

#[tokio::test(start_paused = true)]
async fn zip_empty_first() {
    let result = iter(0..0i32).zip(iter(1..=5)).collect().await;
    assert_eq!(result, Vec::<(i32, i32)>::new());
}

#[tokio::test(start_paused = true)]
async fn zip_both_same_length() {
    let result = iter(1..=5).zip(iter(6..=10)).collect().await;
    assert_eq!(result, vec![(1, 6), (2, 7), (3, 8), (4, 9), (5, 10)]);
}

#[tokio::test(start_paused = true)]
async fn zip_with_async_sources() {
    // Both sides driven concurrently; pairs come out in source order.
    let result = iter(1u64..=3)
        .then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .zip(iter(10u64..=12).then_buffered(3, |x| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            x
        }))
        .collect()
        .await;
    assert_eq!(result, vec![(1, 10), (2, 11), (3, 12)]);
}

// --- take_until ---

#[tokio::test(start_paused = true)]
async fn take_until_stops_on_signal() {
    // Items at 10, 20, 30, 40, 50 ms; signal fires at 35 ms.
    let result = iter(1u64..=5)
        .then_buffered(5, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .take_until(tokio::time::sleep(Duration::from_millis(35)))
        .collect()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_until_source_exhausts_before_signal() {
    let result = iter(1..=3)
        .take_until(tokio::time::sleep(Duration::from_millis(100)))
        .collect()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_until_signal_immediately_ready() {
    let result = iter(1..=5)
        .take_until(std::future::ready(()))
        .collect()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}
