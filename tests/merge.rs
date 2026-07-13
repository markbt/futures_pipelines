use futures_pipelines::{iter, merge_all, Iter, PipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::vec::IntoIter;

// --- merge (binary) ---

#[tokio::test(start_paused = true)]
async fn merge_yields_both_sides() {
    let mut result = iter(1..=3).merge(iter(10..=12)).collect::<Vec<_>>().await;
    result.sort();
    assert_eq!(result, vec![1, 2, 3, 10, 11, 12]);
}

#[tokio::test(start_paused = true)]
async fn merge_heterogeneous_types_no_boxing() {
    // Two different concrete pipeline types with the same Item.
    let a = iter(1..=3).map(|x| x * 10); // Map<Iter<..>>
    let b = iter(1..=2).filter(|x| *x > 0); // Filter<Iter<..>>
    let mut result = a.merge(b).collect::<Vec<_>>().await;
    result.sort();
    assert_eq!(result, vec![1, 2, 10, 20, 30]);
}

#[tokio::test(start_paused = true)]
async fn merge_one_side_empty() {
    let mut left = iter(1..=3).merge(iter(0..0)).collect::<Vec<_>>().await;
    left.sort();
    assert_eq!(left, vec![1, 2, 3]);

    let mut right = iter(0..0).merge(iter(4..=6)).collect::<Vec<_>>().await;
    right.sort();
    assert_eq!(right, vec![4, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn merge_both_empty() {
    let result: Vec<i32> = iter(0..0).merge(iter(0..0)).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}

// A long first side must not starve the second within the drain loop.
#[tokio::test(start_paused = true)]
async fn merge_interleaves_fairly() {
    let result = iter(0..100)
        .merge(iter(1000..1010))
        .take(8)
        .collect::<Vec<_>>()
        .await;
    assert!(
        result.iter().any(|&x| x < 1000),
        "first side missing: {result:?}"
    );
    assert!(
        result.iter().any(|&x| x >= 1000),
        "second side starved: {result:?}"
    );
}

// merge must drive both inners every poll, so a buffered producer on one side
// stays timely even behind a slow downstream.
#[tokio::test(start_paused = true)]
async fn buffered_side_stays_timely_through_merge() {
    let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
    let ml = Arc::clone(&max_late);

    let buffered = iter(1u64..=6).then_buffered(6, |x| async move {
        let t0 = tokio::time::Instant::now();
        let dur = Duration::from_millis(20 * x);
        tokio::time::sleep(dur).await;
        (x, t0.elapsed().saturating_sub(dur))
    });
    let plain = iter(1u64..=3).map(|x| (x + 100, Duration::ZERO));

    buffered
        .merge(plain)
        .then(move |(_, late)| {
            let ml = Arc::clone(&ml);
            async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let mut m = ml.lock().unwrap();
                *m = (*m).max(late);
            }
        })
        .drain()
        .await;

    assert_eq!(
        *max_late.lock().unwrap(),
        Duration::ZERO,
        "buffered side stalled behind merge"
    );
}

// --- merge_all (N-ary) ---

#[tokio::test(start_paused = true)]
async fn merge_all_interleaves_many() {
    let ps = vec![iter(vec![1, 2]), iter(vec![3, 4]), iter(vec![5, 6])];
    let mut result = merge_all(ps).collect::<Vec<_>>().await;
    result.sort();
    assert_eq!(result, vec![1, 2, 3, 4, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn merge_all_single_passthrough() {
    let ps = vec![iter(vec![1, 2, 3])];
    let result = merge_all(ps).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn merge_all_empty() {
    let ps: Vec<Iter<IntoIter<i32>>> = vec![];
    let result: Vec<i32> = merge_all(ps).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}
