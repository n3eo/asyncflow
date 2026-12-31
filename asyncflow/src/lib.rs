//! Facade for the asyncflow stream APIs.
//!
//! Re-exports the workspace crates: `core` provides the stream processing
//! types and the parallel task driver, `state` provides typed per-key state.
//! Unkeyed streams use `futures::StreamExt` directly; keyed streams wrap their
//! source in `core::KeyedStream` via `core::KeyByExt::key_by`, whose inherent
//! operators shadow the same-named `StreamExt` methods.
//!
//! # Examples
//!
//! ```
//! use asyncflow::core::KeyByExt;
//! use asyncflow::core::futures::{StreamExt, executor::block_on, stream};
//! use asyncflow::state::state::HashMapState;
//!
//! let output = block_on(async {
//!     stream::iter([1, 2, 3])
//!         .key_by(|value| value % 2)
//!         .map::<HashMapState, _, _>(async |_key, value, _state| value * 2)
//!         .collect::<Vec<_>>()
//!         .await
//! });
//!
//! assert_eq!(output.len(), 3);
//! ```

pub use asyncflow_core as core;
pub use asyncflow_state as state;
