use crate::map_ok::MapOk;
use crate::TryPipeline;

/// Extension methods for every [`TryPipeline`] — pipelines whose items are
/// `Result`s.
///
/// Mirrors [`futures::TryStreamExt`](futures_util::TryStreamExt). The adaptors
/// are **error-transparent** (they pass `Err` items through unchanged and never
/// cancel sibling in-flight futures); only the terminals short-circuit on the
/// first `Err`. Import this alongside
/// [`PipelineExt`](crate::PipelineExt) — the method names don't collide, so a
/// chain can freely mix `map`/`filter` with `map_ok`/`and_then`.
pub trait TryPipelineExt: TryPipeline + Sized {
    /// Apply a sync function to the `Ok` value of each item, passing `Err` items
    /// through unchanged.
    ///
    /// See [`MapOk`].
    fn map_ok<U, F>(self, func: F) -> MapOk<Self, F>
    where
        F: FnMut(Self::Ok) -> U,
    {
        MapOk::new(self, func)
    }
}

impl<P: TryPipeline> TryPipelineExt for P {}
