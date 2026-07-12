use crate::err_into::ErrInto;
use crate::inspect_err::InspectErr;
use crate::inspect_ok::InspectOk;
use crate::map_err::MapErr;
use crate::map_ok::MapOk;
use crate::try_filter::TryFilter;
use crate::try_filter_map::TryFilterMap;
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

    /// Apply a sync function to the `Err` value of each item, passing `Ok` items
    /// through unchanged.
    ///
    /// See [`MapErr`].
    fn map_err<E2, F>(self, func: F) -> MapErr<Self, F>
    where
        F: FnMut(Self::Error) -> E2,
    {
        MapErr::new(self, func)
    }

    /// Convert the `Err` value of each item into another error type via
    /// [`Into`], passing `Ok` items through unchanged.
    ///
    /// See [`ErrInto`].
    fn err_into<E2>(self) -> ErrInto<Self, E2>
    where
        Self::Error: Into<E2>,
    {
        ErrInto::new(self)
    }

    /// Call a function on the `Ok` value of each item for side effects, passing
    /// every item through unchanged.
    ///
    /// See [`InspectOk`].
    fn inspect_ok<F>(self, func: F) -> InspectOk<Self, F>
    where
        F: FnMut(&Self::Ok),
    {
        InspectOk::new(self, func)
    }

    /// Call a function on the `Err` value of each item for side effects, passing
    /// every item through unchanged.
    ///
    /// See [`InspectErr`].
    fn inspect_err<F>(self, func: F) -> InspectErr<Self, F>
    where
        F: FnMut(&Self::Error),
    {
        InspectErr::new(self, func)
    }

    /// Keep only `Ok` items matching a sync predicate, passing every `Err` item
    /// through unchanged.
    ///
    /// See [`TryFilter`].
    fn try_filter<F>(self, func: F) -> TryFilter<Self, F>
    where
        F: FnMut(&Self::Ok) -> bool,
    {
        TryFilter::new(self, func)
    }

    /// Filter and transform `Ok` items with a fallible sync function, passing
    /// every `Err` item through unchanged.
    ///
    /// The function returns `Result<Option<U>, Error>`: `Ok(None)` drops the
    /// item, `Ok(Some(u))` yields `Ok(u)`, and `Err(e)` yields `Err(e)`.
    ///
    /// See [`TryFilterMap`].
    fn try_filter_map<U, F>(self, func: F) -> TryFilterMap<Self, F>
    where
        F: FnMut(Self::Ok) -> Result<Option<U>, Self::Error>,
    {
        TryFilterMap::new(self, func)
    }
}

impl<P: TryPipeline> TryPipelineExt for P {}
