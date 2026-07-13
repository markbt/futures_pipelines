use std::fmt;

/// The error a per-item timeout adaptor yields when an item does not arrive in
/// time.
#[cfg_attr(
    feature = "tokio",
    doc = "See [`PipelineTokioExt::timeout`](crate::tokio::PipelineTokioExt::timeout)."
)]
///
/// It is deliberately runtime-agnostic — not `tokio`'s own `Elapsed` — so a
/// `timeout`-wrapped pipeline is a [`TryPipeline`](crate::TryPipeline)`<Error =
/// Elapsed>` no matter which runtime produced it (a future async-std `timeout`
/// would yield the same type).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed(());

impl Elapsed {
    // Only the timeout adaptors construct this; gated so it isn't dead code when
    // no runtime feature is enabled.
    #[cfg(feature = "tokio")]
    pub(crate) fn new() -> Self {
        Elapsed(())
    }
}

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for Elapsed {}
