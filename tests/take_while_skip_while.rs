use futures_pipelines::{iter, PipelineExt};
use tokio::time::Duration;

// These tests exercise the buffered path: with then_buffered, items are
// pre-computed and sit in a ready queue across poll cycles. They confirm that
// take_while/scan/fuse do not discard buffered items that should be delivered.

#[tokio::test(start_paused = true)]
async fn take_while_with_buffered_inner_delivers_correct_prefix() {
    // All futures complete at staggered times so the ready queue fills up
    // across multiple poll cycles before take_while sees any items.
    let result = iter(1u64..=5)
        .then_buffered(5, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .take_while(|x| *x < 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn scan_with_buffered_inner_terminates_correctly() {
    let result = iter(1u64..=5)
        .then_buffered(5, |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 10)).await;
            x
        })
        .scan(0u64, |acc, x| {
            *acc += x;
            if *acc > 6 {
                None
            } else {
                Some(*acc)
            }
        })
        .collect::<Vec<_>>()
        .await;
    // acc: 1→1, 2→3, 3→6, 4 would push to 10 > 6 → terminates
    assert_eq!(result, vec![1, 3, 6]);
}

#[tokio::test(start_paused = true)]
async fn fuse_with_buffered_inner_delivers_all_items() {
    let result = iter(1u64..=5)
        .then_buffered(5, |x| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            x
        })
        .fuse()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

// --- take_while ---

#[tokio::test(start_paused = true)]
async fn take_while_yields_prefix() {
    let result = iter(1..=5).take_while(|x| *x < 4).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_while_all_match() {
    let result = iter(1..=5)
        .take_while(|x| *x < 10)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn take_while_none_match() {
    let result = iter(1..=5)
        .take_while(|x| *x > 10)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn take_while_empty_source() {
    let result = iter(0..0i32)
        .take_while(|x| *x < 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn take_while_stops_after_first_failure() {
    // Items after the failing item are not visited even if they would pass.
    let mut seen = Vec::new();
    let result = iter([1, 2, 5, 3, 4])
        .inspect(|x| seen.push(*x))
        .take_while(|x| *x < 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2]);
    assert_eq!(seen, vec![1, 2, 5]); // 5 is seen (and dropped), 3 and 4 are not
}

// --- skip_while ---

#[tokio::test(start_paused = true)]
async fn skip_while_drops_prefix() {
    let result = iter(1..=5).skip_while(|x| *x < 4).collect::<Vec<_>>().await;
    assert_eq!(result, vec![4, 5]);
}

#[tokio::test(start_paused = true)]
async fn skip_while_all_skipped() {
    let result = iter(1..=5)
        .skip_while(|x| *x < 10)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn skip_while_none_skipped() {
    let result = iter(1..=5)
        .skip_while(|x| *x > 10)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn skip_while_empty_source() {
    let result = iter(0..0i32)
        .skip_while(|x| *x < 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn skip_while_yields_rest_even_if_they_would_match() {
    // After predicate fails once, remaining items pass through unconditionally.
    let result = iter([1, 2, 5, 3, 4])
        .skip_while(|x| *x < 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![5, 3, 4]);
}

// --- scan ---

#[tokio::test(start_paused = true)]
async fn scan_running_sum() {
    let result = iter(1..=5)
        .scan(0, |acc, x| {
            *acc += x;
            Some(*acc)
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 3, 6, 10, 15]);
}

#[tokio::test(start_paused = true)]
async fn scan_terminates_on_none() {
    let result = iter(1..=10)
        .scan(0, |acc, x| {
            *acc += x;
            if *acc > 10 {
                None
            } else {
                Some(*acc)
            }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 3, 6, 10]);
}

#[tokio::test(start_paused = true)]
async fn scan_empty_source() {
    let result = iter(0..0i32)
        .scan(0, |acc, x| {
            *acc += x;
            Some(*acc)
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// --- fuse ---

#[tokio::test(start_paused = true)]
async fn fuse_passes_items_through() {
    let result = iter(1..=5).fuse().collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn fuse_empty_source() {
    let result = iter(0..0i32).fuse().collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}
