//! Shared internals for subexecutor combinators (those that hold in-flight
//! futures or buffered results, e.g. [`ThenBuffered`](crate::then_buffered),
//! [`ThenBufferedUnordered`](crate::then_buffered_unordered),
//! [`FlatMapBuffered`](crate::flat_map_buffered)).

use std::task::Poll;

/// The final decision of a subexecutor combinator's
/// [`poll`](crate::Pipeline::poll): stay `Pending` while it still holds
/// buffered results or in-flight futures, and only propagate the inner
/// pipeline's completion (`inner_poll`, which may be `Ready(())`) once it
/// holds nothing of its own.
///
/// This centralizes the invariant that a combinator must never report
/// `Ready(())` while work remains — the "premature completion" bug class.
/// Call it as the tail expression of `poll`, passing the already-computed
/// `inner_poll` (the invariant requires driving the inner pipeline first,
/// unconditionally, so it is always available by this point):
///
/// ```ignore
/// settle(!this.next.is_empty() || !this.curr.is_empty(), inner_poll)
/// ```
///
/// Note that the caller is still responsible for computing `has_pending`
/// over *all* of its buffers — omitting one (e.g. the in-flight set) is
/// exactly the premature-completion bug, and this helper cannot catch it.
pub(crate) fn settle(has_pending: bool, inner_poll: Poll<()>) -> Poll<()> {
    if has_pending {
        Poll::Pending
    } else {
        inner_poll
    }
}

#[cfg(test)]
mod tests {
    use super::settle;
    use std::task::Poll;

    #[test]
    fn pending_while_work_remains_even_if_inner_is_done() {
        // The whole point: never propagate Ready while we still hold work.
        assert_eq!(settle(true, Poll::Ready(())), Poll::Pending);
        assert_eq!(settle(true, Poll::Pending), Poll::Pending);
    }

    #[test]
    fn propagates_inner_when_nothing_pending() {
        assert_eq!(settle(false, Poll::Ready(())), Poll::Ready(()));
        assert_eq!(settle(false, Poll::Pending), Poll::Pending);
    }
}
