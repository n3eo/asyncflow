use std::task::{Context, Poll};

use flume::Sender;
use futures::Stream;

use super::{
    ChannelStream,
    driver::{Driver, DriverStatus, Source, shared_driver},
};

/// Duplicates every source item into multiple channel-backed streams.
pub trait Duplicates: Stream + Sized {
    /// Returns `times` streams, each receiving a clone of every source item.
    ///
    /// Polling an output drives the shared source; no background task or async
    /// runtime is required. Items must implement [`Clone`].
    fn duplicates(self, times: usize) -> Vec<ChannelStream<Self::Item>>
    where
        Self: 'static,
        Self::Item: Clone + 'static,
    {
        let (senders, receivers) = channels(times);
        let driver = shared_driver(Box::new(DuplicatesDriver {
            source: Source::new(self),
            senders,
        }));

        receivers
            .into_iter()
            .map(|receiver| ChannelStream::with_driver(receiver, driver.clone()))
            .collect()
    }
}

impl<S> Duplicates for S where S: Stream {}

/// Routes one source item to every output channel.
struct DuplicatesDriver<S, T> {
    source: Source<S>,
    senders: Vec<Sender<T>>,
}

impl<S, T> Driver for DuplicatesDriver<S, T>
where
    S: Stream<Item = T> + 'static,
    T: Clone + 'static,
{
    /// Polls the source and clones each item to all output channels.
    fn poll(&mut self, cx: &mut Context<'_>) -> DriverStatus {
        match self.source.poll_source(cx) {
            Poll::Ready(Some(item)) => {
                for (output, sender) in self.senders.iter().enumerate() {
                    if sender.send(item.clone()).is_err() {
                        return DriverStatus::Error(output);
                    }
                }
                DriverStatus::Item
            }
            Poll::Ready(None) => DriverStatus::Done,
            Poll::Pending => DriverStatus::Pending,
        }
    }
}

/// Creates a sender and receiver pair for every requested output.
fn channels<T>(times: usize) -> (Vec<Sender<T>>, Vec<flume::Receiver<T>>) {
    let mut senders = Vec::with_capacity(times);
    let mut receivers = Vec::with_capacity(times);

    for _ in 0..times {
        let (sender, receiver) = flume::unbounded();
        senders.push(sender);
        receivers.push(receiver);
    }

    (senders, receivers)
}

#[cfg(test)]
mod tests {
    use futures::{StreamExt, executor::block_on, stream};

    use super::*;
    use crate::{Merge, RoutingError};

    #[test]
    fn duplicates_clones_every_item() {
        let outputs = stream::iter(vec![1, 2, 3]).duplicates(2);
        let items = block_on(async {
            outputs
                .combine()
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        });

        assert_eq!(items, vec![1, 1, 2, 2, 3, 3]);
    }

    #[test]
    fn dropped_output_returns_an_error() {
        let mut outputs = stream::iter(vec![1, 2, 3]).duplicates(2);
        let dropped = outputs.remove(0);
        let remaining = outputs.remove(0);
        drop(dropped);

        let items: Vec<_> = block_on(remaining.collect());

        assert!(
            items
                .iter()
                .any(|item| { matches!(item, Err(RoutingError::OutputDropped { output: 0 })) })
        );
    }

    #[test]
    fn outputs_can_be_consumed_independently() {
        let mut outputs = stream::iter(vec![1, 2, 3]).duplicates(2);
        let first = outputs.remove(0);
        let second = outputs.remove(0);

        let first_items = block_on(async {
            first
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        });
        let second_items = block_on(async {
            second
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        });

        assert_eq!(first_items, vec![1, 2, 3]);
        assert_eq!(second_items, vec![1, 2, 3]);
    }

    #[test]
    fn zero_outputs_produce_an_empty_combined_stream() {
        let outputs = stream::iter(vec![1, 2, 3]).duplicates(0);
        let items = block_on(outputs.combine().collect::<Vec<_>>());

        assert!(items.is_empty());
    }
}
