use futures_pipelines::{iter, Pipeline, PipelineExt};

fn make_pipeline(double: bool) -> impl Pipeline<Item = i32> {
    if double {
        iter(1..=3).map(|x| x * 2).left_pipeline()
    } else {
        iter(1..=3).filter(|x| *x != 2).right_pipeline()
    }
}

#[tokio::test(start_paused = true)]
async fn either_yields_left_items() {
    assert_eq!(make_pipeline(true).collect::<Vec<_>>().await, vec![2, 4, 6]);
}

#[tokio::test(start_paused = true)]
async fn either_yields_right_items() {
    assert_eq!(make_pipeline(false).collect::<Vec<_>>().await, vec![1, 3]);
}

fn make_pipeline_empty(double: bool) -> impl Pipeline<Item = i32> {
    if double {
        iter([] as [i32; 0]).map(|x| x * 2).left_pipeline()
    } else {
        iter([] as [i32; 0]).filter(|x| *x != 2).right_pipeline()
    }
}

#[tokio::test(start_paused = true)]
async fn either_left_empty_source() {
    assert_eq!(
        make_pipeline_empty(true).collect::<Vec<_>>().await,
        Vec::<i32>::new()
    );
}

#[tokio::test(start_paused = true)]
async fn either_right_empty_source() {
    assert_eq!(
        make_pipeline_empty(false).collect::<Vec<_>>().await,
        Vec::<i32>::new()
    );
}
