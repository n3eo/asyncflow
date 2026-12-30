//! Runtime-agnostic stream duplication, merging, and hash-based splitting.
//!
//! The adapters use a **pull-based driver**:
//!
//! 1. [`Duplicates::duplicates`] and [`Split::split`] create one `flume` channel
//!    per output and one shared driver that owns the original stream.
//! 2. Polling a [`ChannelStream`] polls that driver before receiving from its
//!    channel. The driver routes source items into the channels.
//! 3. `flume` buffers routed items, so outputs can be consumed independently.
//! 4. [`Merge`] polls the outputs round-robin, which also drives the source.
//!
//! No background task or async runtime is spawned. If none of the outputs is
//! polled, the original source is not polled. `Rc<RefCell<_>>` is used for the
//! shared driver because these adapters are intentionally single-threaded.
//!
//! A dropped output produces [`RoutingError::OutputDropped`]. Normal source
//! completion instead ends the affected stream with `None`.

mod channel;
mod combine;
mod driver;
mod duplicates;
mod error;
mod split;

pub use channel::ChannelStream;
pub use combine::{Combine, Merge};
pub use duplicates::Duplicates;
pub use error::RoutingError;
pub use split::Split;
