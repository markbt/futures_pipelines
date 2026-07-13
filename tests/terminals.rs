use futures_pipelines::{iter, PipelineExt};

// --- find ---

#[tokio::test(start_paused = true)]
async fn find_returns_first_match() {
    let result = iter(1..=5).find(|x| *x == 3).await;
    assert_eq!(result, Some(3));
}

#[tokio::test(start_paused = true)]
async fn find_returns_none_when_no_match() {
    let result = iter(1..=5).find(|x| *x == 10).await;
    assert_eq!(result, None);
}

#[tokio::test(start_paused = true)]
async fn find_empty_source() {
    let result = iter(0..0i32).find(|x| *x == 3).await;
    assert_eq!(result, None);
}

#[tokio::test(start_paused = true)]
async fn find_short_circuits() {
    let mut seen = Vec::new();
    let result = iter(1..=10)
        .inspect(|x| seen.push(*x))
        .find(|x| *x == 3)
        .await;
    assert_eq!(result, Some(3));
    assert_eq!(seen, vec![1, 2, 3]);
}

// --- find_map ---

#[tokio::test(start_paused = true)]
async fn find_map_returns_first_some() {
    let result = iter(1..=5)
        .find_map(|x| if x % 2 == 0 { Some(x * 10) } else { None })
        .await;
    assert_eq!(result, Some(20));
}

#[tokio::test(start_paused = true)]
async fn find_map_returns_none_when_no_match() {
    let result = iter(1..=5i32)
        .find_map(|x| if x > 10 { Some(x) } else { None })
        .await;
    assert_eq!(result, None);
}

#[tokio::test(start_paused = true)]
async fn find_map_empty_source() {
    let result = iter(0..0i32)
        .find_map(|x| if x > 0 { Some(x) } else { None })
        .await;
    assert_eq!(result, None);
}

// --- position ---

#[tokio::test(start_paused = true)]
async fn position_returns_correct_index() {
    let result = iter(1..=5).position(|x| *x == 3).await;
    assert_eq!(result, Some(2));
}

#[tokio::test(start_paused = true)]
async fn position_returns_none_when_no_match() {
    let result = iter(1..=5).position(|x| *x == 10).await;
    assert_eq!(result, None);
}

#[tokio::test(start_paused = true)]
async fn position_empty_source() {
    let result = iter(0..0i32).position(|x| *x == 3).await;
    assert_eq!(result, None);
}

#[tokio::test(start_paused = true)]
async fn position_short_circuits() {
    let mut seen = Vec::new();
    let result = iter(1..=10)
        .inspect(|x| seen.push(*x))
        .position(|x| *x == 4)
        .await;
    assert_eq!(result, Some(3));
    assert_eq!(seen, vec![1, 2, 3, 4]);
}

// --- last ---

#[tokio::test(start_paused = true)]
async fn last_returns_final_item() {
    let result = iter(1..=5).last().await;
    assert_eq!(result, Some(5));
}

#[tokio::test(start_paused = true)]
async fn last_empty_returns_none() {
    let result = iter(0..0i32).last().await;
    assert_eq!(result, None);
}

// --- nth ---

#[tokio::test(start_paused = true)]
async fn nth_zero_returns_first() {
    let result = iter(1..=5).nth(0).await;
    assert_eq!(result, Some(1));
}

#[tokio::test(start_paused = true)]
async fn nth_returns_item_at_index() {
    let result = iter(1..=5).nth(2).await;
    assert_eq!(result, Some(3));
}

#[tokio::test(start_paused = true)]
async fn nth_past_end_returns_none() {
    let result = iter(1..=5).nth(10).await;
    assert_eq!(result, None);
}

#[tokio::test(start_paused = true)]
async fn nth_empty_source() {
    let result = iter(0..0i32).nth(0).await;
    assert_eq!(result, None);
}

#[tokio::test(start_paused = true)]
async fn nth_short_circuits() {
    let mut seen = Vec::new();
    let result = iter(1..=10).inspect(|x| seen.push(*x)).nth(3).await;
    assert_eq!(result, Some(4));
    assert_eq!(seen, vec![1, 2, 3, 4]);
}

// --- fold ---

#[tokio::test(start_paused = true)]
async fn fold_sum() {
    let result = iter(1..=5).fold(0, |acc, x| acc + x).await;
    assert_eq!(result, 15);
}

#[tokio::test(start_paused = true)]
async fn fold_product() {
    let result = iter(1..=5).fold(1, |acc, x| acc * x).await;
    assert_eq!(result, 120);
}

#[tokio::test(start_paused = true)]
async fn fold_empty_returns_init() {
    let result = iter(0..0).fold(42, |acc, x| acc + x).await;
    assert_eq!(result, 42);
}

// --- count ---

#[tokio::test(start_paused = true)]
async fn count_items() {
    let result = iter(1..=8).count().await;
    assert_eq!(result, 8);
}

#[tokio::test(start_paused = true)]
async fn count_empty() {
    let result = iter(0..0).count().await;
    assert_eq!(result, 0);
}

// --- collect ---

#[tokio::test(start_paused = true)]
async fn collect_all_items() {
    let result = iter(1..=5).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn collect_empty() {
    let result = iter(0..0i32).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn collect_preserves_order() {
    let result = iter([10, 3, 7, 1, 4]).collect::<Vec<_>>().await;
    assert_eq!(result, vec![10, 3, 7, 1, 4]);
}

// --- for_each ---

#[tokio::test(start_paused = true)]
async fn for_each_visits_all_items() {
    let mut seen = Vec::new();
    iter(1..=5).for_each(|x| seen.push(x)).await;
    assert_eq!(seen, vec![1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn for_each_empty() {
    let mut count = 0usize;
    iter(0..0i32).for_each(|_| count += 1).await;
    assert_eq!(count, 0);
}

// --- any ---

#[tokio::test(start_paused = true)]
async fn any_returns_true_when_match_found() {
    let result = iter(1..=5).any(|x| x == 3).await;
    assert!(result);
}

#[tokio::test(start_paused = true)]
async fn any_returns_false_when_no_match() {
    let result = iter(1..=5).any(|x| x == 10).await;
    assert!(!result);
}

#[tokio::test(start_paused = true)]
async fn any_empty_returns_false() {
    let result = iter(0..0i32).any(|_| true).await;
    assert!(!result);
}

#[tokio::test(start_paused = true)]
async fn any_short_circuits() {
    let mut seen = Vec::new();
    let result = iter(1..=10)
        .inspect(|x| seen.push(*x))
        .any(|x| x == 5)
        .await;
    assert!(result);
    assert_eq!(seen, vec![1, 2, 3, 4, 5]);
}

// --- all ---

#[tokio::test(start_paused = true)]
async fn all_returns_true_when_all_match() {
    let result = iter(1..=5).all(|x| x > 0).await;
    assert!(result);
}

#[tokio::test(start_paused = true)]
async fn all_returns_false_when_any_fails() {
    let result = iter(1..=5).all(|x| x != 3).await;
    assert!(!result);
}

#[tokio::test(start_paused = true)]
async fn all_empty_returns_true() {
    let result = iter(0..0i32).all(|_| false).await;
    assert!(result);
}

#[tokio::test(start_paused = true)]
async fn all_short_circuits() {
    let mut seen = Vec::new();
    let result = iter(1..=10)
        .inspect(|x| seen.push(*x))
        .all(|x| x != 3)
        .await;
    assert!(!result);
    assert_eq!(seen, vec![1, 2, 3]);
}
