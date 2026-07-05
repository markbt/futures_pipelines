use futures_pipelines::{iter, PipelineExt};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn flat_map_yields_all_items() {
    let result = iter(1i32..=3).flat_map(|x| [x, x * 10]).collect().await;
    assert_eq!(result, vec![1, 10, 2, 20, 3, 30]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_preserves_inner_order() {
    // Items within each inner iterator must arrive in order.
    let result = iter(0u32..3)
        .flat_map(|x| x * 10..x * 10 + 4)
        .collect()
        .await;
    assert_eq!(result, vec![0, 1, 2, 3, 10, 11, 12, 13, 20, 21, 22, 23]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_with_some_empty_inner() {
    // Source items that map to empty iterators must be skipped silently.
    let result = iter(0i32..=4)
        .flat_map(|x| if x % 2 == 0 { vec![x] } else { vec![] })
        .collect()
        .await;
    assert_eq!(result, vec![0, 2, 4]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_all_empty_inner() {
    let result = iter(1..=3).flat_map(|_| Vec::<i32>::new()).collect().await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn flat_map_empty_source() {
    let result = iter([] as [i32; 0])
        .flat_map(|x| [x, x + 1])
        .collect()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn flat_map_single_item_single_expansion() {
    let result = iter([42i32]).flat_map(|x| [x]).collect().await;
    assert_eq!(result, vec![42]);
}

#[tokio::test(start_paused = true)]
async fn flat_map_with_string_expansion() {
    let result = iter(["hello world", "foo bar"])
        .flat_map(|s| s.split_whitespace().map(str::to_owned))
        .collect()
        .await;
    assert_eq!(result, vec!["hello", "world", "foo", "bar"]);
}

// FlatMap must work correctly when the inner source is an async pipeline.
#[tokio::test(start_paused = true)]
async fn flat_map_with_async_inner() {
    let result = iter(1u32..=4)
        .then_buffered(4, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        })
        .flat_map(|x| [x, x * 10])
        .collect()
        .await;
    assert_eq!(result, vec![1, 10, 2, 20, 3, 30, 4, 40]);
}

// Feeding flat_map into a terminal.
#[tokio::test(start_paused = true)]
async fn flat_map_count() {
    let n = iter(1..=5).flat_map(|x| 0..x).count().await;
    // 1 + 2 + 3 + 4 + 5 = 15 items
    assert_eq!(n, 15);
}
