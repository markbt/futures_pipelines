use futures_pipelines::{iter, PipelineExt};

// --- take_while_async ---

#[tokio::test(start_paused = true)]
async fn take_while_async_yields_prefix() {
    let result = iter(1..=6)
        .take_while_async(|x: &i32| {
            let keep = *x < 4;
            async move { keep }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_while_async_all_true() {
    let result = iter(1..=3)
        .take_while_async(|_x: &i32| async move { true })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_while_async_immediate_false() {
    let result = iter(1..=3)
        .take_while_async(|_x: &i32| async move { false })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn take_while_async_empty_source() {
    let result = iter(0..0)
        .take_while_async(|_x: &i32| async move { true })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// --- skip_while_async ---

#[tokio::test(start_paused = true)]
async fn skip_while_async_skips_prefix_yields_rest() {
    let result = iter(1..=6)
        .skip_while_async(|x: &i32| {
            let skip = *x < 4;
            async move { skip }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![4, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn skip_while_async_all_true_yields_nothing() {
    let result = iter(1..=3)
        .skip_while_async(|_x: &i32| async move { true })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn skip_while_async_immediate_false_yields_all() {
    let result = iter(1..=3)
        .skip_while_async(|_x: &i32| async move { false })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn skip_while_async_empty_source() {
    let result = iter(0..0)
        .skip_while_async(|_x: &i32| async move { true })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}

// --- scan_async ---

#[tokio::test(start_paused = true)]
async fn scan_async_threads_state() {
    let result = iter(1..=5)
        .scan_async(0i32, |acc, x| {
            *acc += x;
            let out = *acc;
            async move { Some(out) }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 3, 6, 10, 15]);
}

#[tokio::test(start_paused = true)]
async fn scan_async_terminates_on_none() {
    let result = iter(1..=5)
        .scan_async(0i32, |acc, x| {
            *acc += x;
            let out = *acc;
            async move { (out <= 6).then_some(out) }
        })
        .collect::<Vec<_>>()
        .await;
    // 1, 3, 6, then 10 > 6 -> None -> terminate (11..15 never produced).
    assert_eq!(result, vec![1, 3, 6]);
}

#[tokio::test(start_paused = true)]
async fn scan_async_empty_source() {
    let result = iter(0..0)
        .scan_async(0i32, |acc, x| {
            *acc += x;
            let out = *acc;
            async move { Some(out) }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<i32>::new());
}
