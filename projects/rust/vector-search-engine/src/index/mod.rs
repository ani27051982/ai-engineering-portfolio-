// Author: Animesh Kumar Dubey

//! The vector index: an HNSW graph written for this project, an exact flat baseline,
//! metadata filters and a versioned snapshot format.

pub mod brute;
pub mod filter;
pub mod hnsw;
pub mod metric;
pub mod rng;
pub mod snapshot;

pub use brute::FlatIndex;
pub use filter::{Filter, Metadata};
pub use hnsw::{FilterPolicy, Hit, Hnsw, HnswParams, SearchOutcome, SearchRequest, SearchStats, Strategy};
pub use metric::Metric;
pub use snapshot::SnapshotError;

/// Errors raised by the index.
#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    /// A vector has the wrong number of components.
    #[error("vector has dimension {got}, the collection expects {expected}")]
    DimensionMismatch {
        /// Collection dimension.
        expected: usize,
        /// Dimension received.
        got: usize,
    },
    /// A vector contains NaN or infinity.
    #[error("vector contains NaN or infinite values")]
    NonFinite,
    /// A vector is so long that distances to it overflow.
    #[error("vector values are too large for this metric: distances would overflow")]
    TooLarge,
    /// An id is empty.
    #[error("id must not be empty")]
    EmptyId,
    /// Parameters out of range.
    #[error("invalid index parameters: {0}")]
    InvalidParams(String),
    /// Internal state is inconsistent.
    #[error("index is corrupt: {0}")]
    Corrupt(String),
    /// Snapshot could not be read.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
}
