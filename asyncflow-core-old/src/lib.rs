mod event_time;
mod keyed;
mod stream_routing;

/// Re-export of the `futures` crate for stream utilities and executors.
///
/// ```
/// use asyncflow_core_old::futures::{StreamExt, executor::block_on, stream};
///
/// let values = block_on(stream::iter([1, 2, 3]).map(|value| value * 2).collect::<Vec<_>>());
/// assert_eq!(values, vec![2, 4, 6]);
/// ```
pub use futures;

/// Re-export of the `flume` crate for channel-backed stream pipelines.
///
/// ```
/// use asyncflow_core_old::{ChannelStream, Merge, flume, futures::{StreamExt, executor::block_on}};
///
/// let (sender, receiver) = flume::unbounded();
/// sender.send(42).unwrap();
/// drop(sender);
///
/// let values = block_on(
///     vec![ChannelStream::from(receiver)]
///         .combine()
///         .collect::<Vec<_>>(),
/// )
/// .into_iter()
/// .collect::<Result<Vec<_>, _>>()
/// .unwrap();
/// assert_eq!(values, vec![42]);
/// ```
pub use flume;

pub use event_time::{EventTimeRecord, WithEventTime};
pub use keyed::{AsyncKeyedStreamExt, AsyncStreamExt};
pub use stream_routing::{ChannelStream, Combine, Duplicates, Merge, RoutingError, Split};
