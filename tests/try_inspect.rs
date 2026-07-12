use futures_pipelines::{iter, Pipeline, TryPipelineExt};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::{Arc, Mutex};

async fn collect<P: Pipeline>(pipeline: P) -> Vec<P::Item> {
    let mut p = pin!(pipeline);
    let mut items = Vec::new();
    poll_fn(|cx| {
        let ready = p.as_mut().poll(cx);
        while let Some(item) = p.as_mut().next(cx) {
            items.push(item);
        }
        ready
    })
    .await;
    items
}

#[tokio::test(start_paused = true)]
async fn inspect_ok_sees_only_ok_values_and_passes_all_through() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(3)];
    let result = collect(iter(src).inspect_ok(move |v| s.lock().unwrap().push(*v))).await;
    assert_eq!(result, vec![Ok(1), Err("e"), Ok(3)]);
    assert_eq!(*seen.lock().unwrap(), vec![1, 3]);
}

#[tokio::test(start_paused = true)]
async fn inspect_err_sees_only_err_values_and_passes_all_through() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e1"), Ok(3), Err("e2")];
    let result = collect(iter(src).inspect_err(move |e| s.lock().unwrap().push(*e))).await;
    assert_eq!(result, vec![Ok(1), Err("e1"), Ok(3), Err("e2")]);
    assert_eq!(*seen.lock().unwrap(), vec!["e1", "e2"]);
}

#[tokio::test(start_paused = true)]
async fn inspect_ok_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = collect(iter(src).inspect_ok(|_| panic!("should not be called"))).await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}
