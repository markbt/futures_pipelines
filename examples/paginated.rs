//! `try_unfold` as an async generator: paginated fetching.
//!
//! A common shape — walk a paginated API, yielding individual items across page
//! boundaries until the pages run out — maps directly onto [`try_unfold`]. The
//! generator state is a cursor: the next page to fetch plus a buffer of items
//! left over from the current page. Because `try_unfold` *owns* its state inside
//! the step future, that cursor can be carried across the `await` on each fetch.
//!
//! `fetch_page` returns a `Result`, and the `?` inside the step turns a fetch
//! failure into an `Err` item that ends the generator — so the whole thing is a
//! `TryPipeline` and composes with the rest of the `try_*` layer.
//!
//! Run with: `cargo run --example paginated`

use std::collections::VecDeque;
use std::time::Duration;

use futures_pipelines::{try_unfold, TryPipelineExt};
use tokio::time::sleep;

/// Simulate a network fetch of one page. `Ok(Some(items))` is a page,
/// `Ok(None)` means there are no more pages. (A real one might return `Err`.)
async fn fetch_page(page: u32) -> Result<Option<Vec<u32>>, String> {
    sleep(Duration::from_millis(10)).await; // pretend to hit the network
    println!("  fetch_page({page})");
    Ok(match page {
        0 => Some(vec![1, 2, 3]),
        1 => Some(vec![4, 5, 6]),
        2 => Some(vec![7, 8]),
        _ => None,
    })
}

/// Cursor threaded through the generator: which page to fetch next, and the
/// not-yet-yielded items from the page we most recently fetched.
struct Cursor {
    page: u32,
    buffer: VecDeque<u32>,
}

#[tokio::main]
async fn main() {
    let items = try_unfold(
        Cursor {
            page: 0,
            buffer: VecDeque::new(),
        },
        |mut cur| async move {
            // Refill from the next page(s) whenever the buffer runs dry.
            while cur.buffer.is_empty() {
                match fetch_page(cur.page).await? {
                    Some(page) => {
                        cur.page += 1;
                        cur.buffer.extend(page);
                    }
                    None => return Ok(None), // no more pages: end the pipeline
                }
            }
            let item = cur.buffer.pop_front().unwrap();
            Ok(Some((item, cur)))
        },
    );

    // Flatten the pages into one item stream and collect them.
    let collected: Result<Vec<u32>, String> = items.try_collect::<Vec<_>>().await;
    match &collected {
        Ok(v) => println!("collected {} items: {v:?}", v.len()),
        Err(e) => println!("failed after partial fetch: {e}"),
    }
}
