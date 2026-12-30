use std::{
    cell::RefCell,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use futures::Stream;

/// The result of advancing a source driver once.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverStatus {
    /// A source item was routed to one or more channels.
    Item,
    /// The source ended and no more items can be produced.
    Done,
    /// The source is pending and will wake the current task later.
    Pending,
    /// An output channel was dropped while routing an item.
    Error(usize),
}

/// Polls a source and routes its items to channel senders.
///
/// This trait abstracts over duplication and hash-based splitting. The channel
/// stream only needs to know whether polling produced an item, ended, or is
/// pending; the concrete driver decides where each item goes.
pub(crate) trait Driver {
    /// Advances the source once and returns its routing status.
    fn poll(&mut self, cx: &mut Context<'_>) -> DriverStatus;
}

/// A pinned source stream shared by all outputs of one adapter.
///
/// `duplicates` and `split` each own one `Source` inside their driver. Pinning is
/// necessary because polling a `Stream` requires `Pin<&mut S>`, and some streams
/// must not move after polling starts. Boxing provides a stable address without
/// requiring callers to provide an `Unpin` stream.
pub(crate) struct Source<S> {
    /// Boxing pins the source without requiring `S: Unpin`.
    source: Pin<Box<S>>,
    /// Records whether the source has already ended.
    done: bool,
}

impl<S> Source<S> {
    /// Creates a shared source driver state from a stream.
    pub(crate) fn new(source: S) -> Self {
        Self {
            source: Box::pin(source),
            done: false,
        }
    }

    /// Polls the pinned source and converts its result to a driver status.
    pub(crate) fn poll_source(&mut self, cx: &mut Context<'_>) -> Poll<Option<S::Item>>
    where
        S: Stream,
    {
        if self.done {
            return Poll::Ready(None);
        }

        match self.source.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            Poll::Ready(None) => {
                self.done = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Shared, single-threaded driver state used by channel-backed outputs.
///
/// `Rc` lets every output refer to the same source driver. `RefCell` provides
/// temporary mutable access while an output polls it. This is deliberately not
/// `Arc<Mutex<_>>`: the adapter is single-threaded, and a mutex would imply
/// thread-safe sharing that the polling model does not need.
pub(crate) type SharedDriver = Rc<RefCell<Box<dyn Driver>>>;

/// Creates one shared driver and clones its `Rc` handle into every output.
///
/// Cloning the handle does not duplicate the source or its state; all outputs
/// continue to poll the same driver.
pub(crate) fn shared_driver(driver: Box<dyn Driver>) -> SharedDriver {
    Rc::new(RefCell::new(driver))
}
