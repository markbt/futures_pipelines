use futures_pipelines::{iter, PipelineExt};
use std::cmp::Reverse;

// --- unzip ---

#[tokio::test(start_paused = true)]
async fn unzip_pairs() {
    let (lefts, rights) = iter([(1, 'a'), (2, 'b'), (3, 'c')]).unzip().await;
    assert_eq!(lefts, vec![1, 2, 3]);
    assert_eq!(rights, vec!['a', 'b', 'c']);
}

#[tokio::test(start_paused = true)]
async fn unzip_empty() {
    let (lefts, rights) = iter([] as [(i32, i32); 0]).unzip().await;
    assert_eq!(lefts, Vec::<i32>::new());
    assert_eq!(rights, Vec::<i32>::new());
}

// --- min / max ---

#[tokio::test(start_paused = true)]
async fn min_finds_minimum() {
    assert_eq!(iter([3, 1, 4, 1, 5]).min().await, Some(1));
}

#[tokio::test(start_paused = true)]
async fn max_finds_maximum() {
    assert_eq!(iter([3, 1, 4, 1, 5]).max().await, Some(5));
}

#[tokio::test(start_paused = true)]
async fn min_empty_is_none() {
    assert_eq!(iter([] as [i32; 0]).min().await, None);
}

#[tokio::test(start_paused = true)]
async fn max_empty_is_none() {
    assert_eq!(iter([] as [i32; 0]).max().await, None);
}

#[tokio::test(start_paused = true)]
async fn min_keeps_first_on_equal() {
    // Among equal minimums, the first should be returned.
    let (min_val, min_idx) = iter([(1i32, 0usize), (2, 1), (1, 2)])
        .min_by_key(|&(v, _)| v)
        .await
        .unwrap();
    assert_eq!(min_val, 1);
    assert_eq!(min_idx, 0); // first of the two 1s
}

#[tokio::test(start_paused = true)]
async fn max_keeps_last_on_equal() {
    // Among equal maximums, the last should be returned.
    let (max_val, max_idx) = iter([(1i32, 0usize), (1, 1), (1, 2)])
        .max_by_key(|&(v, _)| v)
        .await
        .unwrap();
    assert_eq!(max_val, 1);
    assert_eq!(max_idx, 2); // last of the three 1s
}

// --- min_by / max_by ---

#[tokio::test(start_paused = true)]
async fn min_by_with_reverse_gives_max() {
    let result = iter([3i32, 1, 4, 1, 5])
        .min_by(|a, b| b.cmp(a)) // reversed: max acts as min
        .await;
    assert_eq!(result, Some(5));
}

#[tokio::test(start_paused = true)]
async fn max_by_with_reverse_gives_min() {
    let result = iter([3i32, 1, 4, 1, 5])
        .max_by(|a, b| b.cmp(a)) // reversed: min acts as max
        .await;
    assert_eq!(result, Some(1));
}

// --- min_by_key / max_by_key ---

#[tokio::test(start_paused = true)]
async fn min_by_key_absolute_value() {
    let result = iter([-5i32, 3, -1, 4])
        .min_by_key(|x| x.unsigned_abs())
        .await;
    assert_eq!(result, Some(-1));
}

#[tokio::test(start_paused = true)]
async fn max_by_key_absolute_value() {
    let result = iter([-5i32, 3, -1, 4])
        .max_by_key(|x| x.unsigned_abs())
        .await;
    assert_eq!(result, Some(-5));
}

#[tokio::test(start_paused = true)]
async fn min_by_key_on_strings() {
    let result = iter(["hello", "hi", "hey"]).min_by_key(|s| s.len()).await;
    assert_eq!(result, Some("hi"));
}

#[tokio::test(start_paused = true)]
async fn max_by_key_on_strings() {
    let result = iter(["hi", "hey", "hello"]).max_by_key(|s| s.len()).await;
    assert_eq!(result, Some("hello"));
}

// --- min_by_key / max_by_key with Reverse for opposite ordering ---

#[tokio::test(start_paused = true)]
async fn min_by_key_reverse() {
    let result = iter([3i32, 1, 4, 1, 5]).min_by_key(|&x| Reverse(x)).await;
    assert_eq!(result, Some(5));
}

// --- sum / product ---

#[tokio::test(start_paused = true)]
async fn sum_integers() {
    let result: i32 = iter(1i32..=5).sum().await;
    assert_eq!(result, 15);
}

#[tokio::test(start_paused = true)]
async fn sum_empty_is_zero() {
    let result: i32 = iter([] as [i32; 0]).sum().await;
    assert_eq!(result, 0);
}

#[tokio::test(start_paused = true)]
async fn product_integers() {
    let result: u64 = iter(1u64..=5).product().await;
    assert_eq!(result, 120);
}

#[tokio::test(start_paused = true)]
async fn product_empty_is_one() {
    let result: u32 = iter([] as [u32; 0]).product().await;
    assert_eq!(result, 1);
}

// --- concat ---

#[tokio::test(start_paused = true)]
async fn concat_strings() {
    let result = iter(["hello", ", ", "world"]).concat().await;
    assert_eq!(result, "hello, world");
}

#[tokio::test(start_paused = true)]
async fn concat_empty() {
    let result = iter([] as [&str; 0]).concat().await;
    assert_eq!(result, "");
}

#[tokio::test(start_paused = true)]
async fn concat_owned_strings() {
    let result = iter(["a".to_string(), "b".to_string(), "c".to_string()])
        .concat()
        .await;
    assert_eq!(result, "abc");
}

// --- partition ---

#[tokio::test(start_paused = true)]
async fn partition_even_odd() {
    let (evens, odds) = iter(1i32..=6).partition(|x| x % 2 == 0).await;
    assert_eq!(evens, vec![2, 4, 6]);
    assert_eq!(odds, vec![1, 3, 5]);
}

#[tokio::test(start_paused = true)]
async fn partition_all_true() {
    let (yes, no) = iter(1i32..=3).partition(|_| true).await;
    assert_eq!(yes, vec![1, 2, 3]);
    assert_eq!(no, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn partition_all_false() {
    let (yes, no) = iter(1i32..=3).partition(|_| false).await;
    assert_eq!(yes, Vec::<i32>::new());
    assert_eq!(no, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn partition_empty() {
    let (yes, no) = iter([] as [i32; 0]).partition(|_| true).await;
    assert_eq!(yes, Vec::<i32>::new());
    assert_eq!(no, Vec::<i32>::new());
}
