//! Stream cloning: broadcasting a stream into multiple consuming streams.
//!
//! Both cloning modes use one pull-based driver and one unbounded `flume`
//! channel per output. Polling any output advances the shared source; no
//! background task or async runtime is required. The driver is deliberately
//! single-threaded (`Rc<RefCell<_>>`), so the returned streams are not `Send`.

use std::{
    cell::RefCell,
    pin::Pin,
    rc::Rc,
    sync::Arc,
    task::{Context, Poll},
};

use flume::{Receiver, Sender, r#async::RecvStream};
use futures::Stream;

/// Clones a stream into multiple consuming streams, broadcasting every item.
///
/// Two cloning modes are supported:
///
/// - *Weak cloning* shares each source item between the clones as an
///   [`Arc`]. Only the reference-counted pointer is cloned, not the item.
/// - *Deep cloning* gives every clone its own `Clone` value of each item,
///   rather than a broadcaster-shared [`Arc`].
///
/// Polling any clone advances the shared source; items are broadcast to all
/// clones. Each output has an unbounded channel, so a slow output buffers
/// items instead of blocking the other outputs. Dropping an output detaches
/// it from subsequent broadcasts. The outputs share a single-threaded driver
/// and must stay on the thread where they were created.
///
/// # Output lifecycle
///
/// The returned streams are owned by the caller. Dropping an output stream
/// disconnects its channel; the driver detects this on the next broadcast
/// and stops sending to that output. This is intentional — outputs are
/// pull-based, and consumers may drop them for early termination,
/// cancellation, or conditional branching. The framework never keeps a
/// dropped output alive.
pub trait CloneStream: Stream + Sized {
    /// Weakly clones this stream into `times` streams sharing each item.
    ///
    /// The source is consumed. Every output yields an [`Arc`] to the same
    /// item allocation, so the item itself is not copied. The item remains
    /// alive until all outputs and buffered copies of its `Arc` are dropped.
    /// The driver moves the original `Arc` into one output instead of cloning
    /// it for every output.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use asyncflow_core::CloneStream;
    /// use asyncflow_core::futures::{executor::block_on, stream};
    ///
    /// let (first, second) = block_on(async {
    ///     let mut outputs = stream::iter([1, 2, 3]).weak_clones(2);
    ///     let first = asyncflow_core::futures::StreamExt::collect::<Vec<_>>(
    ///         outputs.remove(0),
    ///     )
    ///     .await;
    ///     let second = asyncflow_core::futures::StreamExt::collect::<Vec<_>>(
    ///         outputs.remove(0),
    ///     )
    ///     .await;
    ///     (first, second)
    /// });
    ///
    /// assert_eq!(first, vec![Arc::new(1), Arc::new(2), Arc::new(3)]);
    /// assert_eq!(second, first);
    /// assert!(
    ///     first
    ///         .iter()
    ///         .zip(second.iter())
    ///         .all(|(left, right)| Arc::ptr_eq(left, right))
    /// );
    /// ```
    #[must_use = "cloned streams are lazy; not consuming them drops all outputs"]
    fn weak_clones(self, times: usize) -> Vec<impl Stream<Item = Arc<Self::Item>>>
    where
        Self::Item: 'static;

    /// Deeply clones this stream into `times` separately consumable streams.
    ///
    /// The source is consumed. Every output receives a separate `Clone` of
    /// every item rather than a broadcaster-shared [`Arc`]. Independence of
    /// the cloned value's internals depends on `Item`'s `Clone` implementation.
    /// The driver moves the original item into one output and clones only for
    /// the additional connected outputs.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core::CloneStream;
    /// use asyncflow_core::futures::{executor::block_on, stream};
    ///
    /// let (first, second) = block_on(async {
    ///     let mut outputs = stream::iter([1, 2, 3]).deep_clones(2);
    ///     let first = asyncflow_core::futures::StreamExt::collect::<Vec<_>>(
    ///         outputs.remove(0),
    ///     )
    ///     .await;
    ///     let second = asyncflow_core::futures::StreamExt::collect::<Vec<_>>(
    ///         outputs.remove(0),
    ///     )
    ///     .await;
    ///     (first, second)
    /// });
    ///
    /// assert_eq!(first, vec![1, 2, 3]);
    /// assert_eq!(second, vec![1, 2, 3]);
    /// ```
    #[must_use = "cloned streams are lazy; not consuming them drops all outputs"]
    fn deep_clones(self, times: usize) -> Vec<impl Stream<Item = Self::Item>>
    where
        Self::Item: Clone + 'static;
}

impl<S: Stream> CloneStream for S {
    fn weak_clones(self, times: usize) -> Vec<impl Stream<Item = Arc<Self::Item>>>
    where
        Self::Item: 'static,
    {
        broadcast(self, times, Arc::new)
    }

    fn deep_clones(self, times: usize) -> Vec<impl Stream<Item = Self::Item>>
    where
        Self::Item: Clone + 'static,
    {
        broadcast(self, times, |item| item)
    }
}

/// The result of advancing the shared source once.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DriverStatus {
    /// An item was broadcast to the connected outputs.
    Item,
    /// The source is pending and registered the current waker.
    Pending,
    /// The source ended or every output was dropped.
    Done,
}

/// Owns the pinned source and the output channels for one cloning operation.
struct Broadcast<S, F, T>
where
    S: Stream,
    F: FnMut(S::Item) -> T,
{
    source: Pin<Box<S>>,
    senders: Vec<Sender<T>>,
    map: F,
    done: bool,
}

impl<S, F, T> Broadcast<S, F, T>
where
    S: Stream,
    F: FnMut(S::Item) -> T,
{
    fn new(source: S, senders: Vec<Sender<T>>, map: F) -> Self {
        Self {
            source: Box::pin(source),
            senders,
            map,
            done: false,
        }
    }

    /// Polls the source once and broadcasts a ready item to every connected
    /// output. Disconnected outputs are removed from subsequent broadcasts.
    fn poll(&mut self, cx: &mut Context<'_>) -> DriverStatus
    where
        T: Clone + 'static,
    {
        if self.done {
            return DriverStatus::Done;
        }

        match self.source.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => {
                let item = (self.map)(item);
                broadcast_item(&mut self.senders, item);
                if self.senders.is_empty() {
                    self.done = true;
                    DriverStatus::Done
                } else {
                    DriverStatus::Item
                }
            }
            Poll::Ready(None) => {
                self.done = true;
                // Disconnect every output after its buffered items drain.
                self.senders.clear();
                DriverStatus::Done
            }
            Poll::Pending => DriverStatus::Pending,
        }
    }
}

/// Sends an item, returning whether the output is still connected.
///
/// A disconnected output returns the item in `SendError`; dropping that error
/// intentionally detaches the output and releases the unsent value.
fn send_or_detach<T>(sender: &Sender<T>, item: T) -> bool {
    match sender.send(item) {
        Ok(()) => true,
        Err(flume::SendError(_)) => false,
    }
}

/// Broadcasts an item while cloning only for additional outputs.
///
/// Already disconnected outputs are removed before any clone is made. The
/// original item is moved into the last connected output, so `N` connected
/// outputs require at most `N - 1` calls to `Clone::clone`.
fn broadcast_item<T: Clone>(senders: &mut Vec<Sender<T>>, item: T) {
    let mut pending = std::mem::take(senders);
    pending.retain(|sender| !sender.is_disconnected());
    let Some(last) = pending.pop() else {
        return;
    };

    let mut active = Vec::with_capacity(pending.len() + 1);
    for sender in pending {
        if sender.is_disconnected() {
            continue;
        }
        if send_or_detach(&sender, item.clone()) {
            active.push(sender);
        }
    }
    if send_or_detach(&last, item) {
        active.push(last);
    }
    *senders = active;
}

/// One output of a shared broadcast driver.
struct BroadcastOutput<S, F, T: 'static>
where
    S: Stream,
    F: FnMut(S::Item) -> T,
{
    receiver: Pin<Box<RecvStream<'static, T>>>,
    driver: Rc<RefCell<Broadcast<S, F, T>>>,
    done: bool,
}

// Moving this handle moves only the boxed receiver pointer and the `Rc` pointer;
// neither the pinned receiver nor the pinned source changes address.
impl<S, F, T> Unpin for BroadcastOutput<S, F, T>
where
    S: Stream,
    F: FnMut(S::Item) -> T,
{
}

impl<S, F, T> BroadcastOutput<S, F, T>
where
    S: Stream,
    F: FnMut(S::Item) -> T,
{
    fn new(receiver: Receiver<T>, driver: Rc<RefCell<Broadcast<S, F, T>>>) -> Self {
        Self {
            receiver: Box::pin(receiver.into_stream()),
            driver,
            done: false,
        }
    }
}

impl<S, F, T> Stream for BroadcastOutput<S, F, T>
where
    S: Stream,
    F: FnMut(S::Item) -> T,
    T: Clone + 'static,
{
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }

        // Advancing the driver before receiving lets this output drive the
        // source while other outputs retain their own buffered copies.
        let status = this.driver.borrow_mut().poll(cx);
        match this.receiver.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            Poll::Ready(None) => {
                this.done = true;
                Poll::Ready(None)
            }
            Poll::Pending if status == DriverStatus::Done && this.receiver.is_empty() => {
                this.done = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Creates one shared driver and one channel-backed output per requested clone.
fn broadcast<S, F, T>(source: S, times: usize, map: F) -> Vec<BroadcastOutput<S, F, T>>
where
    S: Stream,
    F: FnMut(S::Item) -> T,
    T: Clone + 'static,
{
    let (senders, receivers) = channels(times);
    let driver = Rc::new(RefCell::new(Broadcast::new(source, senders, map)));

    receivers
        .into_iter()
        .map(|receiver| BroadcastOutput::new(receiver, driver.clone()))
        .collect()
}

/// Creates one unbounded channel for every requested output.
fn channels<T>(times: usize) -> (Vec<Sender<T>>, Vec<Receiver<T>>) {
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
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use futures::{executor::block_on, stream};

    use super::CloneStream;

    struct CountedClone {
        value: usize,
        clones: Arc<AtomicUsize>,
    }

    impl Clone for CountedClone {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, Ordering::Relaxed);
            Self {
                value: self.value,
                clones: Arc::clone(&self.clones),
            }
        }
    }

    fn counted_source(clones: Arc<AtomicUsize>) -> impl futures::Stream<Item = CountedClone> {
        stream::iter([0, 1, 2].map(move |value| CountedClone {
            value,
            clones: Arc::clone(&clones),
        }))
    }

    #[test]
    fn weak_clones_share_the_same_item_allocations() {
        block_on(async {
            let mut outputs = stream::iter([1, 2, 3]).weak_clones(2);
            let first = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;
            let second = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            assert_eq!(first, vec![Arc::new(1), Arc::new(2), Arc::new(3)]);
            assert_eq!(second, first);
            assert!(
                first
                    .iter()
                    .zip(second.iter())
                    .all(|(left, right)| Arc::ptr_eq(left, right))
            );
        });
    }

    #[test]
    fn deep_clones_have_independent_owned_items() {
        block_on(async {
            let mut outputs = stream::iter([String::from("a"), String::from("b")]).deep_clones(2);
            let mut first = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;
            let second = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            assert_eq!(first, second);
            if let Some(value) = first.get_mut(0) {
                value.push_str(" changed");
            }
            assert_eq!(second.first().map(String::as_str), Some("a"));
        });
    }

    #[test]
    fn outputs_can_be_consumed_independently() {
        block_on(async {
            let mut outputs = stream::iter([1, 2, 3]).deep_clones(2);
            let first = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;
            let second = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            assert_eq!(first, vec![1, 2, 3]);
            assert_eq!(second, vec![1, 2, 3]);
        });
    }

    #[test]
    fn dropping_an_output_detaches_it_without_stopping_the_others() {
        block_on(async {
            let mut outputs = stream::iter([1, 2, 3]).deep_clones(2);
            drop(outputs.remove(0));
            let remaining = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            assert_eq!(remaining, vec![1, 2, 3]);
        });
    }

    #[test]
    fn outputs_can_be_consumed_concurrently() {
        block_on(async {
            let mut outputs = stream::iter([1, 2, 3]).deep_clones(2);
            let first = outputs.remove(0);
            let second = outputs.remove(0);
            let (first, second) = futures::join!(
                futures::StreamExt::collect::<Vec<_>>(first),
                futures::StreamExt::collect::<Vec<_>>(second)
            );

            assert_eq!(first, vec![1, 2, 3]);
            assert_eq!(second, vec![1, 2, 3]);
        });
    }

    #[test]
    fn pending_sources_are_driven_until_completion() {
        block_on(async {
            let mut state = 0;
            let source = stream::poll_fn(move |cx| {
                state += 1;
                match state {
                    1 | 3 | 5 => {
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }
                    2 => std::task::Poll::Ready(Some(1)),
                    4 => std::task::Poll::Ready(Some(2)),
                    6 => std::task::Poll::Ready(Some(3)),
                    _ => std::task::Poll::Ready(None),
                }
            });
            let mut outputs = source.deep_clones(2);
            let first = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;
            let second = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            assert_eq!(first, vec![1, 2, 3]);
            assert_eq!(second, vec![1, 2, 3]);
        });
    }

    #[test]
    fn clones_accept_sources_with_borrowed_state() {
        let values = vec![1, 2, 3];

        block_on(async {
            let mut outputs = stream::iter(values.iter().copied()).deep_clones(2);
            let first = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;
            let second = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            assert_eq!(first, values);
            assert_eq!(second, values);
        });
    }

    #[test]
    fn deep_clones_move_the_original_into_one_output() {
        let clones = Arc::new(AtomicUsize::new(0));

        block_on(async {
            let mut outputs = counted_source(Arc::clone(&clones)).deep_clones(3);
            let first = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;
            let second = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;
            let third = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            for output in [&first, &second, &third] {
                assert_eq!(
                    output.iter().map(|item| item.value).collect::<Vec<_>>(),
                    vec![0, 1, 2]
                );
            }
        });

        // Three items with three outputs need two clones per item, not three.
        assert_eq!(clones.load(Ordering::Relaxed), 6);
    }

    #[test]
    fn one_deep_clone_does_not_clone_items() {
        let clones = Arc::new(AtomicUsize::new(0));

        block_on(async {
            let mut outputs = counted_source(Arc::clone(&clones)).deep_clones(1);
            let output = futures::StreamExt::collect::<Vec<_>>(outputs.remove(0)).await;

            assert_eq!(
                output.iter().map(|item| item.value).collect::<Vec<_>>(),
                vec![0, 1, 2]
            );
        });

        assert_eq!(clones.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn zero_outputs_return_an_empty_collection() {
        let outputs = stream::iter([1, 2, 3]).weak_clones(0);

        assert!(outputs.is_empty());
    }
}
