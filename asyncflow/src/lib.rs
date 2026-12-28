/// Facade for the asyncflow stream APIs.
///
/// ```
/// use asyncflow::{AsyncKeyedStreamExt, AsyncStreamExt, futures::{StreamExt, executor::block_on, stream}};
///
/// let values = block_on(
///     stream::iter([1, 2])
///         .key_by(|item| item % 2)
///         .unkey()
///         .collect::<Vec<_>>(),
/// );
/// assert_eq!(values, vec![1, 2]);
/// ```
pub use asyncflow_core::{AsyncKeyedStreamExt, AsyncStreamExt, flume, futures};
pub use asyncflow_core::{
    ChannelStream, Combine, Duplicates, EventTimeRecord, Merge, RoutingError, Split, WithEventTime,
};
pub use asyncflow_state as state;

pub use asyncflow_core as core;
