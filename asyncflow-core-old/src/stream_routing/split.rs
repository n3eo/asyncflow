use std::{
    array,
    hash::{Hash, Hasher},
    task::{Context, Poll},
};

use flume::Sender;
use futures::Stream;

use super::{
    ChannelStream,
    driver::{Driver, DriverStatus, Source, shared_driver},
};

/// Splits a stream into streams selected by a hash-based routing strategy.
pub trait Split: Stream + Sized {
    /// Routes each item to output `hash(key(item)) % N`.
    ///
    /// Returns `N` channel streams. The source is driven by polling any output;
    /// no background task or async runtime is required.
    fn split<K, F>(self, key: F, n: usize) -> Vec<ChannelStream<Self::Item>>
    where
        Self: 'static,
        Self::Item: 'static,
        F: FnMut(&Self::Item) -> K + 'static,
        K: Hash,
    {
        let (senders, receivers) = channels(n);
        let driver = shared_driver(Box::new(SplitDriver {
            source: Source::new(self),
            senders,
            key,
        }));

        receivers
            .into_iter()
            .map(|receiver| ChannelStream::with_driver(receiver, driver.clone()))
            .collect()
    }

    /// Routes items like [`Split::split`] and returns a fixed-size array.
    fn split_array<K, F, const N: usize>(self, key: F) -> [ChannelStream<Self::Item>; N]
    where
        Self: 'static,
        Self::Item: 'static,
        F: FnMut(&Self::Item) -> K + 'static,
        K: Hash,
    {
        let outputs = self.split(key, N);
        let mut outputs = outputs.into_iter();

        array::from_fn(|_| {
            outputs
                .next()
                .expect("split_array returns exactly N outputs")
        })
    }
}

impl<S> Split for S where S: Stream {}

/// Routes each source item according to its computed key.
struct SplitDriver<S, T, F> {
    source: Source<S>,
    senders: Vec<Sender<T>>,
    key: F,
}

impl<S, T, K, F> Driver for SplitDriver<S, T, F>
where
    S: Stream<Item = T> + 'static,
    T: 'static,
    K: Hash,
    F: FnMut(&T) -> K + 'static,
{
    /// Polls the source and sends each item to its hash-selected channel.
    fn poll(&mut self, cx: &mut Context<'_>) -> DriverStatus {
        match self.source.poll_source(cx) {
            Poll::Ready(Some(item)) => {
                let output = if self.senders.is_empty() {
                    None
                } else {
                    let mut hasher = std::collections::hash_map::DefaultHasher::new();
                    (self.key)(&item).hash(&mut hasher);
                    Some(hasher.finish() as usize % self.senders.len())
                };

                if let Some(output) = output
                    && self.senders[output].send(item).is_err()
                {
                    return DriverStatus::Error(output);
                }
                DriverStatus::Item
            }
            Poll::Ready(None) => DriverStatus::Done,
            Poll::Pending => DriverStatus::Pending,
        }
    }
}

/// Creates one unbounded channel for every requested output.
fn channels<T>(n: usize) -> (Vec<Sender<T>>, Vec<flume::Receiver<T>>) {
    let mut senders = Vec::with_capacity(n);
    let mut receivers = Vec::with_capacity(n);

    for _ in 0..n {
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
    fn split_routes_items_by_hash_modulo() {
        let input = [1, 2, 3, 4, 5, 6];
        let outputs = Split::split(stream::iter(input), |item| item % 2, 3);
        let items = block_on(async {
            outputs
                .combine()
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        });

        for item in input {
            let output = output_index(item, 3);
            let expected_count = input
                .iter()
                .filter(|candidate| output_index(**candidate, 3) == output)
                .count();
            let actual_count = items
                .iter()
                .filter(|candidate| output_index(**candidate, 3) == output)
                .count();
            assert_eq!(actual_count, expected_count);
        }
        assert_eq!(items.len(), input.len());
    }

    #[test]
    fn split_array_returns_the_requested_number_of_outputs() {
        let outputs: [ChannelStream<_>; 2] =
            stream::iter(vec![1, 2, 3, 4]).split_array(|item| item % 2);
        let combined = Vec::from(outputs).combine();
        let mut items = block_on(async {
            combined
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        });
        items.sort_unstable();

        assert_eq!(items, vec![1, 2, 3, 4]);
    }

    #[test]
    fn dropped_selected_output_returns_an_error() {
        let output_index = output_index(1, 2);
        let mut outputs = Split::split(stream::iter(vec![1, 2, 3]), |item| *item, 2);
        let selected = outputs.remove(output_index);
        let other = outputs.remove(0);
        drop(selected);

        let items: Vec<_> = block_on(other.collect());

        assert!(items.iter().any(|item| {
            matches!(item, Err(RoutingError::OutputDropped { output }) if *output == output_index)
        }));
    }

    #[test]
    fn zero_outputs_discard_the_source() {
        let outputs = Split::split(stream::iter(vec![1, 2, 3]), |item| *item, 0);
        let items = block_on(async {
            outputs
                .combine()
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        });

        assert!(items.is_empty());
    }

    /// Computes the same output index used by the split driver.
    fn output_index<T: Hash>(item: T, n: usize) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        item.hash(&mut hasher);
        hasher.finish() as usize % n
    }
}
