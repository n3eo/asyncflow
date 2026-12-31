//! Stream processing API.
//!
//! Unkeyed streams use [`futures::StreamExt`] directly. Keyed streams are
//! created with [`KeyByExt::key_by`], which wraps the source in a
//! [`KeyedStream`]: its inherent methods (`map`, `filter`, `inspect`,
//! `filter_map`, `unkey`) inject per-key state and shadow the same-named
//! [`futures::StreamExt`] methods during method resolution, so keyed pipelines
//! need no fully qualified syntax. Each stateful keyed operation selects its
//! own `StateStore + Default` backend, with `HashMapState` providing the
//! in-memory option from `asyncflow-state`. The parallel task driver
//! ([`IntoParallelStream`], [`PartitionedStream`]) routes keyed streams across
//! runtime tasks through bounded `flume` channels; its operators are inherent
//! methods on [`PartitionedStream`] and shadow [`futures::StreamExt`] the same
//! way. Stream cloning ([`CloneStream`]) broadcasts shared
//! [`std::sync::Arc`] items or independent owned clones through pull-based
//! `flume` channels. Runtime adapters ([`TaskSpawner`] implementations) live
//! in runtime adapter crates.

mod clone;
mod keyed;
mod parallel;
mod task;

pub use futures;

pub use clone::CloneStream;

pub use keyed::{KeyByExt, Keyed, KeyedStream};
pub use parallel::{IntoParallelStream, PartitionedStream};
pub use task::{JoinError, SpawnError, TaskError, TaskSpawner};
