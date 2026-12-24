//! The data plane's stores: the raw samples the plan's `Scan`s read and the
//! materialized views its precompute writes ([`store`]), the views' window
//! cache and memory budget, their on-disk segments and persistence (and
//! the `persist-N` threads that write them, [`persist_pool`]), the state
//! codecs, and the process-wide series interner.

pub mod memory_budget;
pub mod persist;
pub mod persist_pool;
pub mod segment;
pub mod series_ids;
mod state_codec;
pub mod store;
pub mod window_cache;

/// The largest time, in milliseconds either side of the epoch, the data
/// plane takes a sample at or answers a query at; beyond it a sample is
/// dropped and a query refused, as Prometheus refuses a time it cannot
/// represent. Leaves room for any window offset in the store's windows.
pub const MAX_TIME_MS: i64 = i64::MAX / 4;

/// Milliseconds since the Unix epoch.
pub fn wall_clock_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

pub(crate) mod xor_chunk;
