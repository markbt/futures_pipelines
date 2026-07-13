//! `collect`/`try_collect`/`unzip` are generic over any `Default + Extend`
//! collection (the `futures::StreamExt` convention), not hard-wired to `Vec`.

use futures_pipelines::{iter, PipelineExt, TryPipelineExt};
use std::collections::{BTreeMap, HashSet};

#[tokio::test]
async fn collect_into_string() {
    let s: String = iter(["a", "b", "c"])
        .map(|s| s.to_uppercase())
        .collect()
        .await;
    assert_eq!(s, "ABC");
}

#[tokio::test]
async fn collect_into_map_and_set() {
    let m: BTreeMap<i32, i32> = iter(1..=3).map(|x| (x, x * x)).collect().await;
    assert_eq!(m, BTreeMap::from([(1, 1), (2, 4), (3, 9)]));

    let set: HashSet<i32> = iter([1, 1, 2, 3, 3, 3]).collect().await;
    assert_eq!(set, HashSet::from([1, 2, 3]));
}

#[tokio::test]
async fn collect_turbofish_still_gives_vec() {
    let v = iter(0..3).collect::<Vec<_>>().await;
    assert_eq!(v, vec![0, 1, 2]);
}

#[tokio::test]
async fn unzip_into_non_vec_collections() {
    let (keys, sum): (HashSet<i32>, Vec<char>) = iter([(1, 'a'), (2, 'b'), (1, 'c')]).unzip().await;
    assert_eq!(keys, HashSet::from([1, 2]));
    assert_eq!(sum, vec!['a', 'b', 'c']);
}

#[tokio::test]
async fn try_collect_into_string() {
    let src = vec![Ok::<&str, ()>("x"), Ok("y"), Ok("z")];
    let s: Result<String, ()> = iter(src).try_collect().await;
    assert_eq!(s, Ok("xyz".to_string()));
}

#[tokio::test]
async fn try_collect_short_circuits_into_non_vec() {
    let src = vec![Ok::<i32, &str>(1), Err("boom"), Ok(3)];
    let out: Result<HashSet<i32>, &str> = iter(src).try_collect().await;
    assert_eq!(out, Err("boom"));
}
