//! Parallel keyed streams partitioned across runtime tasks.
//!
//! Harmonized with sequential keyed streams: the same operator names and
//! `Stream<Item = Keyed<K, V>>` items as [`crate::KeyedStream`], but without
//! state access. A sequential keyed stream is the degenerate one-partition case
//! of this contract. This module is the stateless partitioned-execution layer;
//! owned mutable per-key state lives in [`crate::KeyedStream`] on sequential
//! keyed streams.
//!
//! # Driver
//!
//! [`IntoParallelStream::parallel`] eagerly spawns an identity routing stage
//! (a router task plus one worker task per partition over bounded `flume`
//! channels), so spawn failures return [`SpawnError`] up front. Each operator
//! spawns one more stage pulling from the previous stage's output. Items are
//! routed by `hash(key) % partitions`: per-key order is preserved, output
//! order across keys is unspecified, and slow consumers apply backpressure.
//!
//! Task failures surface as a panic when the output stream drains — join
//! handles are carried across chained stages and polled at end of stream, so
//! failures are reported rather than silently dropped. Operator-time spawn
//! failures panic (operator signatures return no `Result`). `unkey` exits the
//! parallel contract. No runtime adapter is provided: [`TaskSpawner`]
//! implementations live in runtime adapter crates.
//!
//! # Closure shape

//! Operator closures take the owned item and return a named `Send` future
//! (`FnMut(Keyed<K, V>) -> Fut` with `Fut: Future + Send`), written as
//! `|| |item| async move { ... }`. Stable Rust cannot name `AsyncFnMut` call
//! futures (the `async_fn_traits` feature is still unstable), so generic async
//! closure futures cannot be proven `Send` for task spawning — this shape is
//! the stable-expressible equivalent.

use std::{
    collections::hash_map::DefaultHasher,
    future::Future,
    hash::{Hash, Hasher},
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use futures::{Stream, StreamExt, stream};

use crate::{Keyed, SpawnError, TaskSpawner};

/// Bound for every router/worker/output channel; slow consumers apply
/// backpressure to the router and the source.
const CHANNEL_CAPACITY: usize = 32;

/// Supervised task handles, carried across chained stages.
type Handles<Sp> = Vec<Pin<Box<<Sp as TaskSpawner>::JoinHandle<()>>>>;

/// Wraps a receiver as a `Stream` (flume 0.12 has no `Stream` impl).
fn receiver_stream<T>(receiver: flume::Receiver<T>) -> Pin<Box<dyn Stream<Item = T> + Send>>
where
    T: Send + 'static,
{
    Box::pin(stream::unfold(receiver, |receiver| async move {
        receiver
            .recv_async()
            .await
            .ok()
            .map(|item| (item, receiver))
    }))
}

/// A plain stream produced by a parallel stage, supervising the stage's tasks.
///
/// When the output drains, the carried join handles are polled: any task
/// failure panics with the join error instead of being silently dropped, and
/// the stream ends once all tasks finished cleanly.
pub struct StageOutput<T, Sp: TaskSpawner> {
    stream: Pin<Box<dyn Stream<Item = T> + Send>>,
    receiver: flume::Receiver<T>,
    handles: Handles<Sp>,
    terminated: bool,
}

impl<T, Sp: TaskSpawner> StageOutput<T, Sp> {
    fn new(receiver: flume::Receiver<T>, handles: Handles<Sp>) -> Self
    where
        T: Send + 'static,
    {
        Self {
            stream: receiver_stream(receiver.clone()),
            receiver,
            handles,
            terminated: false,
        }
    }

    /// Splits off the raw receiver (for chaining the next stage) and the
    /// supervised task handles (carried to the next stage's supervision).
    fn into_parts(self) -> (flume::Receiver<T>, Handles<Sp>) {
        (self.receiver, self.handles)
    }
}

impl<T, Sp: TaskSpawner> Stream for StageOutput<T, Sp> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();
        if !this.terminated {
            match this.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => return Poll::Ready(Some(item)),
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => this.terminated = true,
            }
        }
        // Output drained: report task failures, end once all tasks finished.
        let mut pending = Vec::new();
        for mut handle in this.handles.drain(..) {
            match handle.as_mut().poll(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(err)) => panic!("parallel stage task failed: {err:?}"),
                Poll::Pending => pending.push(handle),
            }
        }
        this.handles = pending;
        if this.handles.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

/// A keyed stream partitioned across runtime tasks.
///
/// Created by [`IntoParallelStream::parallel`]. Each operator spawns one more
/// routing stage pulling from the previous stage's output.
///
/// The operators (`map`, `filter`, `inspect`, `filter_map`, `unkey`) are
/// inherent methods: they take precedence over the same-named
/// [`futures::StreamExt`] methods during method resolution, so parallel
/// pipelines need no fully qualified syntax even with `StreamExt` imported.
/// They are the stateless counterpart of [`crate::KeyedStream`]'s operators —
/// the same names and item contract, without per-key state access. Closures
/// take the owned item and return a named `Send` future (see the module docs).
///
/// Parallel-specific guarantees: per-key order is preserved; output order
/// across keys is unspecified.
pub struct PartitionedStream<K, V, Sp: TaskSpawner> {
    stage: StageOutput<Keyed<K, V>, Sp>,
    spawner: Sp,
    partitions: NonZeroUsize,
}

// The spawner is only used through `&self` on the polling thread and is never
// polled in place, so moving the stream after pinning is sound.
impl<K, V, Sp: TaskSpawner> Unpin for PartitionedStream<K, V, Sp> {}

impl<K, V, Sp: TaskSpawner> Stream for PartitionedStream<K, V, Sp> {
    type Item = Keyed<K, V>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.get_mut().stage).poll_next(cx)
    }
}

impl<K, V, Sp> PartitionedStream<K, V, Sp>
where
    K: Eq + Hash + Clone + Send + 'static,
    V: Send + 'static,
    Sp: TaskSpawner,
{
    fn new(
        source: Pin<Box<dyn Stream<Item = Keyed<K, V>> + Send>>,
        partitions: NonZeroUsize,
        spawner: Sp,
    ) -> Result<Self, SpawnError<Sp::Error>> {
        let stage = spawn_stage(source, &spawner, partitions, Vec::new(), || {
            |item: Keyed<K, V>| async move { Some(item) }
        })?;
        Ok(Self {
            stage,
            spawner,
            partitions,
        })
    }

    /// Spawns one more routing stage applying `make_step`'s per-worker
    /// closures, carrying task supervision forward to the returned stream.
    fn chain<O, MakeStep, Step, StepFut>(self, make_step: MakeStep) -> PartitionedStream<K, O, Sp>
    where
        O: Send + 'static,
        MakeStep: Fn() -> Step,
        Step: FnMut(Keyed<K, V>) -> StepFut + Send + 'static,
        StepFut: Future<Output = Option<Keyed<K, O>>> + Send + 'static,
    {
        let (receiver, handles) = self.stage.into_parts();
        let stage = match spawn_stage(
            receiver_stream(receiver),
            &self.spawner,
            self.partitions,
            handles,
            make_step,
        ) {
            Ok(stage) => stage,
            Err(err) => panic!("failed to spawn parallel stage: {err:?}"),
        };
        PartitionedStream {
            stage,
            spawner: self.spawner,
            partitions: self.partitions,
        }
    }

    /// Maps each value while preserving its key.
    ///
    /// `factory` builds one closure per partition worker.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::num::NonZeroUsize;
    /// use asyncflow_core::{IntoParallelStream, KeyByExt};
    /// use asyncflow_core::futures::stream;
    ///
    /// let parallel = stream::iter([1, 2, 3])
    ///     .key_by(|value| value % 2)
    ///     .parallel(NonZeroUsize::new(2).unwrap(), spawner)?;
    /// let output = parallel.map(|| |item| async move { item.value * 2 });
    /// ```
    pub fn map<F, Fut, O>(self, factory: impl Fn() -> F) -> PartitionedStream<K, O, Sp>
    where
        F: FnMut(Keyed<K, V>) -> Fut + Send + 'static,
        Fut: Future<Output = O> + Send + 'static,
        O: Send + 'static,
    {
        self.chain(move || {
            let mut map = factory();
            move |item: Keyed<K, V>| {
                let key = item.key.clone();
                let fut = map(item);
                async move {
                    Some(Keyed {
                        key,
                        value: fut.await,
                    })
                }
            }
        })
    }

    /// Retains keyed items for which the closure returns `Some(item)`.
    ///
    /// `factory` builds one closure per partition worker.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::num::NonZeroUsize;
    /// use asyncflow_core::{IntoParallelStream, KeyByExt};
    /// use asyncflow_core::futures::stream;
    ///
    /// let parallel = stream::iter([1, 2, 3])
    ///     .key_by(|value| value % 2)
    ///     .parallel(NonZeroUsize::new(2).unwrap(), spawner)?;
    /// let output = parallel.filter(|| |item| async move { (item.value > 1).then_some(item) });
    /// ```
    pub fn filter<F, Fut>(self, factory: impl Fn() -> F) -> PartitionedStream<K, V, Sp>
    where
        F: FnMut(Keyed<K, V>) -> Fut + Send + 'static,
        Fut: Future<Output = Option<Keyed<K, V>>> + Send + 'static,
    {
        self.chain(factory)
    }

    /// Calls the closure with each item, yielding the item it returns.
    ///
    /// `factory` builds one closure per partition worker.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::num::NonZeroUsize;
    /// use asyncflow_core::{IntoParallelStream, KeyByExt};
    /// use asyncflow_core::futures::stream;
    ///
    /// let parallel = stream::iter([1, 2, 3])
    ///     .key_by(|value| value % 2)
    ///     .parallel(NonZeroUsize::new(2).unwrap(), spawner)?;
    /// let output = parallel.inspect(|| |item| async move {
    ///     println!("{}: {}", item.key, item.value);
    ///     item
    /// });
    /// ```
    pub fn inspect<F, Fut>(self, factory: impl Fn() -> F) -> PartitionedStream<K, V, Sp>
    where
        F: FnMut(Keyed<K, V>) -> Fut + Send + 'static,
        Fut: Future<Output = Keyed<K, V>> + Send + 'static,
    {
        self.chain(move || {
            let mut inspect = factory();
            move |item: Keyed<K, V>| {
                let fut = inspect(item);
                async move { Some(fut.await) }
            }
        })
    }

    /// Maps keyed values and retains only outputs wrapped in `Some`.
    ///
    /// `factory` builds one closure per partition worker.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::num::NonZeroUsize;
    /// use asyncflow_core::{IntoParallelStream, KeyByExt};
    /// use asyncflow_core::futures::stream;
    ///
    /// let parallel = stream::iter([1, 2, 3])
    ///     .key_by(|value| value % 2)
    ///     .parallel(NonZeroUsize::new(2).unwrap(), spawner)?;
    /// let output = parallel.filter_map(|| |item| async move {
    ///     (item.value > 1).then_some(item.value * 2)
    /// });
    /// ```
    pub fn filter_map<F, Fut, O>(self, factory: impl Fn() -> F) -> PartitionedStream<K, O, Sp>
    where
        F: FnMut(Keyed<K, V>) -> Fut + Send + 'static,
        Fut: Future<Output = Option<O>> + Send + 'static,
        O: Send + 'static,
    {
        self.chain(move || {
            let mut map = factory();
            move |item: Keyed<K, V>| {
                let key = item.key.clone();
                let fut = map(item);
                async move { fut.await.map(|value| Keyed { key, value }) }
            }
        })
    }

    /// Removes keys while mapping each value.
    ///
    /// The output is a plain merged stream of values: without keys the
    /// parallel contract no longer applies, so this exits the keyed parallel
    /// contract. `factory` builds one closure per partition worker.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::num::NonZeroUsize;
    /// use asyncflow_core::{IntoParallelStream, KeyByExt};
    /// use asyncflow_core::futures::stream;
    ///
    /// let parallel = stream::iter([1, 2, 3])
    ///     .key_by(|value| value % 2)
    ///     .parallel(NonZeroUsize::new(2).unwrap(), spawner)?;
    /// let output = parallel.unkey(|| |item| async move { item.value });
    /// ```
    pub fn unkey<F, Fut>(self, factory: impl Fn() -> F) -> impl Stream<Item = V>
    where
        F: FnMut(Keyed<K, V>) -> Fut + Send + 'static,
        Fut: Future<Output = V> + Send + 'static,
    {
        let (receiver, handles) = self.stage.into_parts();
        match spawn_stage(
            receiver_stream(receiver),
            &self.spawner,
            self.partitions,
            handles,
            move || {
                let mut map = factory();
                move |item: Keyed<K, V>| {
                    let fut = map(item);
                    async move { Some(fut.await) }
                }
            },
        ) {
            Ok(stage) => stage,
            Err(err) => panic!("failed to spawn parallel stage: {err:?}"),
        }
    }
}

/// Spawns one routing stage: a router task distributing items by
/// `hash(key) % partitions` to per-partition worker tasks running `make_step`'s
/// closures, all sending to a shared bounded output channel. `parent_handles`
/// from upstream stages are carried into the returned supervision.
fn spawn_stage<K, Vin, O, Sp, MakeStep, Step, StepFut>(
    upstream: Pin<Box<dyn Stream<Item = Keyed<K, Vin>> + Send>>,
    spawner: &Sp,
    partitions: NonZeroUsize,
    parent_handles: Handles<Sp>,
    make_step: MakeStep,
) -> Result<StageOutput<O, Sp>, SpawnError<Sp::Error>>
where
    K: Hash + Send + 'static,
    Vin: Send + 'static,
    O: Send + 'static,
    Sp: TaskSpawner,
    MakeStep: Fn() -> Step,
    Step: FnMut(Keyed<K, Vin>) -> StepFut + Send + 'static,
    StepFut: Future<Output = Option<O>> + Send + 'static,
{
    let (output_sender, output_receiver) = flume::bounded(CHANNEL_CAPACITY);
    let mut worker_senders = Vec::with_capacity(partitions.get());
    let mut worker_receivers = Vec::with_capacity(partitions.get());
    for _ in 0..partitions.get() {
        let (sender, receiver) = flume::bounded(CHANNEL_CAPACITY);
        worker_senders.push(sender);
        worker_receivers.push(receiver);
    }

    let mut handles = parent_handles;
    handles.push(Box::pin(spawner.spawn(route(upstream, worker_senders))?));
    for receiver in worker_receivers {
        let output = output_sender.clone();
        let step = make_step();
        handles.push(Box::pin(spawner.spawn(work(receiver, output, step))?));
    }
    drop(output_sender);

    Ok(StageOutput::new(output_receiver, handles))
}

/// Router task: distributes items to workers by `hash(key) % partitions`.
/// Stops early when a worker is gone (fail fast); the failure surfaces through
/// the stage's join handles.
async fn route<K, Vin>(
    mut upstream: Pin<Box<dyn Stream<Item = Keyed<K, Vin>> + Send>>,
    senders: Vec<flume::Sender<Keyed<K, Vin>>>,
) where
    K: Hash,
{
    let partitions = senders.len();
    while let Some(item) = upstream.next().await {
        let mut hasher = DefaultHasher::new();
        item.key.hash(&mut hasher);
        let index = (hasher.finish() as usize) % partitions;
        match senders.get(index) {
            Some(sender) => {
                if sender.send_async(item).await.is_err() {
                    break;
                }
            }
            None => break,
        }
    }
}

/// Worker task: applies the stage's step closure to each routed item and
/// forwards outputs, skipping `None` outputs (filter/filter_map). Exits when
/// the input channel closes or the consumer is gone.
async fn work<K, Vin, O, Step, StepFut>(
    receiver: flume::Receiver<Keyed<K, Vin>>,
    output: flume::Sender<O>,
    mut step: Step,
) where
    Step: FnMut(Keyed<K, Vin>) -> StepFut,
    StepFut: Future<Output = Option<O>> + Send,
{
    while let Ok(item) = receiver.recv_async().await {
        let Some(mapped) = step(item).await else {
            continue;
        };
        if output.send_async(mapped).await.is_err() {
            break;
        }
    }
}

/// Converts an explicit keyed stream into a hash-partitioned parallel stream.
pub trait IntoParallelStream<K, V>: Stream<Item = Keyed<K, V>> + Sized {
    /// Partitions items by `hash(key) % partitions` using runtime tasks.
    ///
    /// An identity routing stage is spawned eagerly, so spawn failures are
    /// reported up front through [`SpawnError`]. Task failures during
    /// execution surface as a panic when the output stream drains.
    ///
    /// Round-robin partitioning and merging are not part of this contract.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::num::NonZeroUsize;
    /// use asyncflow_core::{IntoParallelStream, KeyByExt};
    /// use asyncflow_core::futures::stream;
    ///
    /// let output = stream::iter([1, 2, 3])
    ///     .key_by(|value| value % 2)
    ///     .parallel(NonZeroUsize::new(2).unwrap(), spawner)?;
    /// ```
    fn parallel<S>(
        self,
        partitions: NonZeroUsize,
        spawner: S,
    ) -> Result<PartitionedStream<K, V, S>, SpawnError<S::Error>>
    where
        K: Eq + Hash + Clone + Send + 'static,
        V: Send + 'static,
        S: TaskSpawner;
}

impl<T, K, V> IntoParallelStream<K, V> for T
where
    T: Stream<Item = Keyed<K, V>> + Send + 'static,
    K: Eq + Hash + Clone + Send + 'static,
    V: Send + 'static,
{
    fn parallel<S>(
        self,
        partitions: NonZeroUsize,
        spawner: S,
    ) -> Result<PartitionedStream<K, V, S>, SpawnError<S::Error>>
    where
        S: TaskSpawner,
    {
        PartitionedStream::new(Box::pin(self), partitions, spawner)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        future::Future,
        num::NonZeroUsize,
        pin::Pin,
        task::{Context, Poll},
    };

    use futures::{StreamExt, executor::block_on, stream};

    use super::IntoParallelStream;
    use crate::{JoinError, KeyByExt, Keyed, SpawnError, TaskError, TaskSpawner};

    /// A minimal `TaskSpawner` running each task on its own OS thread.
    struct ThreadSpawner;

    struct ThreadJoinHandle<T> {
        receiver: futures::channel::oneshot::Receiver<std::thread::Result<T>>,
    }

    impl<T> Future for ThreadJoinHandle<T> {
        type Output = Result<T, JoinError<Infallible>>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            match Pin::new(&mut self.receiver).poll(cx) {
                Poll::Ready(Ok(Ok(value))) => Poll::Ready(Ok(value)),
                Poll::Ready(Ok(Err(_))) => Poll::Ready(Err(TaskError::Panic.into())),
                Poll::Ready(Err(_)) => Poll::Ready(Err(TaskError::Cancelled.into())),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    impl TaskSpawner for ThreadSpawner {
        type Error = Infallible;
        type JoinHandle<T> = ThreadJoinHandle<T>;

        fn spawn<F>(
            &self,
            future: F,
        ) -> Result<Self::JoinHandle<F::Output>, SpawnError<Self::Error>>
        where
            F: Future + Send + 'static,
            F::Output: Send + 'static,
        {
            let (sender, receiver) = futures::channel::oneshot::channel();
            std::thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    futures::executor::block_on(future)
                }));
                let _ = sender.send(result);
            });
            Ok(ThreadJoinHandle { receiver })
        }

        fn spawn_local<F>(
            &self,
            _future: F,
        ) -> Result<Self::JoinHandle<F::Output>, SpawnError<Self::Error>>
        where
            F: Future + 'static,
            F::Output: 'static,
        {
            panic!("spawn_local is not supported by the test thread spawner")
        }
    }

    struct RejectingSpawner;

    impl TaskSpawner for RejectingSpawner {
        type Error = Infallible;
        type JoinHandle<T> = ThreadJoinHandle<T>;

        fn spawn<F>(
            &self,
            _future: F,
        ) -> Result<Self::JoinHandle<F::Output>, SpawnError<Self::Error>>
        where
            F: Future + Send + 'static,
            F::Output: Send + 'static,
        {
            Err(TaskError::Cancelled.into())
        }

        fn spawn_local<F>(
            &self,
            _future: F,
        ) -> Result<Self::JoinHandle<F::Output>, SpawnError<Self::Error>>
        where
            F: Future + 'static,
            F::Output: 'static,
        {
            Err(TaskError::Cancelled.into())
        }
    }

    #[test]
    fn parallel_map_preserves_per_key_order() {
        block_on(async {
            let mapped = stream::iter(0..100)
                .key_by(|value| value % 4)
                .parallel(NonZeroUsize::new(4).unwrap(), ThreadSpawner)
                .unwrap()
                .map(|| |item| async move { item.value * 2 });
            let output = mapped.collect::<Vec<_>>().await;

            // Per-key relative order matches the input order.
            for key in 0..4 {
                let expected: Vec<i32> = (0..100)
                    .filter(|value| value % 4 == key)
                    .map(|value| value * 2)
                    .collect();
                let actual: Vec<i32> = output
                    .iter()
                    .filter(|item| item.key == key)
                    .map(|item| item.value)
                    .collect();
                assert_eq!(actual, expected, "per-key order for key {key}");
            }

            // All items arrive exactly once (order across keys is unspecified).
            let mut sorted = output;
            sorted.sort_by_key(|item| item.value);
            let expected: Vec<Keyed<i32, i32>> = (0..100)
                .map(|value| Keyed {
                    key: value % 4,
                    value: value * 2,
                })
                .collect();
            assert_eq!(sorted, expected);
        });
    }

    #[test]
    fn parallel_filter_and_unkey() {
        block_on(async {
            let filtered = stream::iter(0..50)
                .key_by(|value| value % 3)
                .parallel(NonZeroUsize::new(3).unwrap(), ThreadSpawner)
                .unwrap()
                .filter(|| |item| async move { (item.value % 2 == 0).then_some(item) });
            let mut output = filtered.collect::<Vec<_>>().await;
            output.sort_by_key(|item| item.value);
            let expected: Vec<Keyed<i32, i32>> = (0..50)
                .filter(|value| value % 2 == 0)
                .map(|value| Keyed {
                    key: value % 3,
                    value,
                })
                .collect();
            assert_eq!(output, expected);

            let unkeyed = stream::iter(0..50)
                .key_by(|value| value % 3)
                .parallel(NonZeroUsize::new(3).unwrap(), ThreadSpawner)
                .unwrap()
                .unkey(|| |item| async move { item.value * 10 });
            let mut values = unkeyed.collect::<Vec<_>>().await;
            values.sort();
            let expected: Vec<i32> = (0..50).map(|value| value * 10).collect();
            assert_eq!(values, expected);
        });
    }

    #[test]
    #[should_panic(expected = "parallel stage task failed")]
    fn parallel_worker_panic_surfaces_when_the_stream_drains() {
        block_on(async {
            let mapped = stream::iter(0..20)
                .key_by(|value| value % 2)
                .parallel(NonZeroUsize::new(2).unwrap(), ThreadSpawner)
                .unwrap()
                .map(|| {
                    |item| async move {
                        if item.value == 5 {
                            panic!("boom");
                        }
                        item.value
                    }
                });
            let _ = mapped.collect::<Vec<_>>().await;
        });
    }

    #[test]
    fn parallel_reports_spawn_failures_up_front() {
        let result = stream::iter([1, 2, 3])
            .key_by(|value| value % 2)
            .parallel(NonZeroUsize::new(2).unwrap(), RejectingSpawner);
        assert!(result.is_err());
    }
}
