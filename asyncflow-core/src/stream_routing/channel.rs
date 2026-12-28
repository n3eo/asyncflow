use std::{
    pin::Pin,
    task::{Context, Poll},
};

use flume::Receiver;
use futures::Stream;

use super::{
    RoutingError,
    driver::{DriverStatus, SharedDriver},
};

/// An owned stream backed by a `flume` channel.
///
/// Streams returned by adapters share a source driver. Polling an output may
/// advance that driver and buffer items for the other outputs.
pub struct ChannelStream<T: 'static> {
    stream: Pin<Box<flume::r#async::RecvStream<'static, T>>>,
    driver: Option<SharedDriver>,
    done: bool,
    failed: bool,
}

impl<T: 'static> ChannelStream<T> {
    /// Creates a channel stream without an attached source driver.
    pub(crate) fn new(receiver: Receiver<T>) -> Self {
        Self {
            stream: Box::pin(receiver.into_stream()),
            driver: None,
            done: false,
            failed: false,
        }
    }

    /// Creates a channel stream attached to a shared source driver.
    pub(crate) fn with_driver(receiver: Receiver<T>, driver: SharedDriver) -> Self {
        Self {
            stream: Box::pin(receiver.into_stream()),
            driver: Some(driver),
            done: false,
            failed: false,
        }
    }

    /// Returns whether the channel currently contains no buffered items.
    fn is_empty(&self) -> bool {
        self.stream.is_empty()
    }
}

impl<T: 'static> From<Receiver<T>> for ChannelStream<T> {
    /// Converts a `flume` receiver into an owned stream.
    fn from(receiver: Receiver<T>) -> Self {
        Self::new(receiver)
    }
}

impl<T: 'static> Stream for ChannelStream<T> {
    type Item = Result<T, RoutingError>;

    /// Polls the shared source before receiving from this output's channel.
    ///
    /// Polling an output is what advances the original stream. If the source
    /// routed an item to another output instead, this channel remains empty and
    /// returns `Pending` until that output is polled or the source wakes it.
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.failed {
            return Poll::Ready(None);
        }

        let driver_status = self
            .driver
            .as_ref()
            .map(|driver| driver.borrow_mut().poll(cx));
        match driver_status {
            Some(DriverStatus::Done) => self.done = true,
            Some(DriverStatus::Error(output)) => {
                self.failed = true;
                return Poll::Ready(Some(Err(RoutingError::output_dropped(output))));
            }
            Some(DriverStatus::Item | DriverStatus::Pending) | None => {}
        }

        match self.stream.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(Ok(item))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending if self.done && self.is_empty() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
