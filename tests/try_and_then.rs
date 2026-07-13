use futures_pipelines::{iter, PipelineExt, TryPipelineExt};

#[tokio::test(start_paused = true)]
async fn and_then_transforms_ok_and_passes_err() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(3)];
    let result = iter(src)
        .and_then(|x| async move { Ok::<i32, &str>(x * 10) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(10), Err("e"), Ok(30)]);
}

#[tokio::test(start_paused = true)]
async fn and_then_function_can_produce_error_in_position() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result = iter(src)
        .and_then(|x| async move {
            if x == 2 {
                Err("bad")
            } else {
                Ok(x)
            }
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(1), Err("bad"), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn and_then_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .and_then(|x| async move { Ok::<i32, &str>(x) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[tokio::test(start_paused = true)]
async fn or_else_recovers_err_and_passes_ok() {
    let src: Vec<Result<i32, i32>> = vec![Ok(1), Err(2), Ok(3)];
    let result = iter(src)
        .or_else(|e| async move { Ok::<i32, String>(e * 100) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(1), Ok(200), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn or_else_can_change_error_type() {
    let src: Vec<Result<i32, i32>> = vec![Ok(1), Err(2)];
    let result = iter(src)
        .or_else(|e| async move { Err::<i32, String>(format!("wrapped: {e}")) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![Ok(1), Err("wrapped: 2".to_string())]);
}

#[tokio::test(start_paused = true)]
async fn or_else_empty_source() {
    let src: Vec<Result<i32, i32>> = vec![];
    let result = iter(src)
        .or_else(|e| async move { Ok::<i32, String>(e) })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, Vec::<Result<i32, String>>::new());
}
