use std::{
    collections::VecDeque,
    pin::Pin,
    task::{Context, Poll},
};

use futures::Stream;

use super::{ChannelStream, RoutingError};

/// Merges channel-backed streams by polling them round-robin.
pub trait Merge<T: 'static>: IntoIterator<Item = ChannelStream<T>> + Sized {
    /// Combines these streams into one stream.
    ///
    /// Active streams are polled in round-robin order. Normally completed
    /// streams are removed after their buffered items are drained. Errors from
    /// dropped output channels are forwarded as [`RoutingError`] items.
    fn combine(self) -> Combine<T> {
        Combine::new(self)
    }
}

impl<T: 'static, I> Merge<T> for I where I: IntoIterator<Item = ChannelStream<T>> {}

/// A stream that merges channel-backed streams.
///
/// `VecDeque` supports the two operations required by round-robin polling:
/// removing the next stream from the front and returning it to the back.
/// Moving a pinned stream moves only its box pointer, not the stream itself.
/// Normally completed streams are not returned to the queue. A dropped output
/// channel is different: it produces [`RoutingError::OutputDropped`] rather than
/// being silently treated as normal completion.
///
/// An index-based round-robin could avoid these queue operations, but it would
/// require additional bookkeeping for closed slots and active-stream counts.
/// Removing from a `Vec` by index could also shift every remaining element.
/// The current representation is therefore simpler and has efficient amortized
/// O(1) front removal and back insertion; benchmarking would be needed before
/// replacing it with a more complex index-based representation.
pub struct Combine<T: 'static> {
    streams: VecDeque<Pin<Box<ChannelStream<T>>>>,
}

impl<T: 'static> Combine<T> {
    /// Creates a merger from any iterable of channel streams.
    fn new<I>(streams: I) -> Self
    where
        I: IntoIterator<Item = ChannelStream<T>>,
    {
        Self {
            streams: streams.into_iter().map(Box::pin).collect(),
        }
    }
}

impl<T: 'static> Stream for Combine<T> {
    type Item = Result<T, RoutingError>;

    /// Polls each active stream once, rotating the queue after every poll.
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let stream_count = this.streams.len();

        for _ in 0..stream_count {
            let Some(mut stream) = this.streams.pop_front() else {
                return Poll::Ready(None);
            };

            match stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => {
                    this.streams.push_back(stream);
                    return Poll::Ready(Some(item));
                }
                Poll::Ready(None) => {}
                Poll::Pending => this.streams.push_back(stream),
            }
        }

        if this.streams.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::{StreamExt, executor::block_on};

    use super::*;

    #[test]
    fn combine_drains_streams_with_different_lengths() {
        let (sender_one, receiver_one) = flume::unbounded();
        let (sender_two, receiver_two) = flume::unbounded();

        for item in [1, 2, 3] {
            sender_one.send(item).unwrap();
        }
        for item in [1, 2, 3, 4, 5, 6] {
            sender_two.send(item).unwrap();
        }
        drop(sender_one);
        drop(sender_two);

        let outputs = vec![
            ChannelStream::from(receiver_one),
            ChannelStream::from(receiver_two),
        ];
        let items = block_on(async {
            outputs
                .combine()
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        });

        assert_eq!(items, vec![1, 1, 2, 2, 3, 3, 4, 5, 6]);
    }
}
