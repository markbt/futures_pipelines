use crate::Pipeline;

/// A [`Pipeline`] whose items are `Result`s.
///
/// `TryPipeline` is to [`Pipeline`] what
/// [`futures::TryStream`](futures_util::TryStream) is to
/// [`futures::Stream`](futures_util::Stream): a subtrait, automatically
/// implemented for every `Pipeline` whose `Item` is a `Result<T, E>`, that
/// re-exposes the success and error types as the associated types
/// [`Ok`](TryPipeline::Ok) and [`Error`](TryPipeline::Error). This lets
/// [`TryPipelineExt`](crate::TryPipelineExt) bound its combinators on those
/// types without every method having to spell out `Item = Result<..>`.
///
/// ## Errors are ordinary items
///
/// Supporting fallibility needs **no change** to the
/// [`poll`](Pipeline::poll)/[`next`](Pipeline::next) protocol or the subexecutor
/// invariant: an error is simply an `Err` item delivered by `next()` like any
/// other. Fallible *adaptors* (`map_ok`, `and_then`, …) are **error-transparent**
/// — they pass `Err` items through unchanged and never cancel sibling in-flight
/// futures. Only the *terminals* (`try_fold`, `try_collect`, `try_for_each`, …)
/// short-circuit, stopping at the first `Err`.
///
/// You rarely name this trait directly; import
/// [`TryPipelineExt`](crate::TryPipelineExt) to get the `try_*` combinators.
pub trait TryPipeline: Pipeline<Item = Result<Self::Ok, Self::Error>> {
    /// The success type carried by `Ok` items.
    type Ok;
    /// The error type carried by `Err` items.
    type Error;
}

impl<P, T, E> TryPipeline for P
where
    P: Pipeline<Item = Result<T, E>>,
{
    type Ok = T;
    type Error = E;
}
