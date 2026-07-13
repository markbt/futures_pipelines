// Plain generic combinator structs auto-derive Send when their type
// parameters do; nothing here should require manual Send impls. These are
// compile-time guards, not runtime tests — if something later breaks
// auto-Send (an accidentally introduced Rc, a raw pointer, an unbounded
// trait object field), this fails to compile here instead of only
// surfacing the first time someone tries to spawn a chain onto a
// multi-threaded runtime.
use futures_pipelines::{iter, try_unfold, unfold, PipelineExt, TryPipelineExt};

fn assert_send<T: Send>(_: &T) {}

#[test]
fn boxed_pipeline_is_send() {
    let p = iter(1..=3).map(|x| x * 2).boxed();
    assert_send(&p);
}

#[test]
fn representative_combinator_chain_is_send() {
    let p = iter(1..=3)
        .map(|x| x * 2)
        .filter(|x| *x > 0)
        .then(|x| async move { x })
        .then_buffered(4, |x| async move { x })
        .zip(iter(4..=6));
    assert_send(&p);
}

#[test]
fn representative_try_chain_is_send() {
    let p = iter(vec![Ok::<i32, String>(1), Err("x".to_string())])
        .map_ok(|x| x * 2)
        .map_err(|e| e)
        .try_filter(|x| *x > 0)
        .try_take_while(|x| *x < 100)
        .try_skip_while(|x| *x < 0)
        .try_take_while_async(|x| {
            let x = *x;
            async move { Ok::<bool, String>(x < 100) }
        })
        .and_then(|x| async move { Ok::<i32, String>(x + 1) })
        .and_then_buffered(4, |x| async move { Ok::<i32, String>(x) })
        .and_then_buffered_unordered(4, |x| async move { Ok::<i32, String>(x) });
    assert_send(&p);
}

#[test]
fn try_buffered_and_unfold_chains_are_send() {
    let b = iter(vec![Ok::<_, String>(async { Ok::<i32, String>(1) })]).try_buffered(2);
    assert_send(&b);
    let u = try_unfold(0u32, |n| async move {
        Ok::<_, String>((n < 3).then_some((n, n + 1)))
    });
    assert_send(&u);
}

#[test]
fn boxed_try_chain_is_send() {
    let p = iter(vec![Ok::<i32, String>(1)])
        .and_then(|x| async move { Ok::<i32, String>(x * 2) })
        .boxed();
    assert_send(&p);
}

#[test]
fn merge_and_unfold_chains_are_send() {
    let m = iter(1..=3).map(|x| x * 2).merge(iter(4..=6));
    assert_send(&m);
    let u = unfold(0u32, |n| async move { (n < 3).then_some((n, n + 1)) });
    assert_send(&u);
}
