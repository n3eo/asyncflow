use std::{
    future::Future,
    hash::Hash,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use asyncflow_state::state::State;
use dashmap::DashMap;
use futures::Stream;
use pin_project_lite::pin_project;

/// Extension methods for turning a stream into a keyed stream.
pub trait AsyncStreamExt: Stream + Sized {
    /// Associates each item with the key returned from `getter`.
    ///
    /// Each key has an independent [`State`] value available to [`AsyncKeyedStreamExt::map`].
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core_old::{AsyncKeyedStreamExt, AsyncStreamExt};
    /// use futures::{executor::block_on, stream};
    ///
    /// let input = stream::iter(vec![1, 2, 3]);
    /// let items: Vec<_> = block_on(futures::StreamExt::collect(
    ///     input.key_by(|item| item % 2).unkey(),
    /// ));
    ///
    /// assert_eq!(items, vec![1, 2, 3]);
    /// ```
    fn key_by<K, F>(self, getter: F) -> KeyBy<Self, F, K>
    where
        K: Eq + Hash + Clone + Send + Sync + 'static,
        F: FnMut(&Self::Item) -> K,
    {
        KeyBy::new(self, getter)
    }
}

impl<S> AsyncStreamExt for S where S: Stream {}

/// Extension methods for mapping keyed items with their key's owned state.
pub trait AsyncKeyedStreamExt: Stream + Sized {
    /// The key used to select state.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;

    #[doc(hidden)]
    fn keyed_states(&self) -> Arc<DashMap<Self::Key, State>>;

    #[doc(hidden)]
    fn poll_keyed(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(Self::Key, Self::Item)>>;

    /// Applies an async mapper to each keyed item.
    ///
    /// The mapper receives the key, the item, and that key's owned [`State`].
    /// The future must return the state with its output so the stream can store
    /// it for the key's next item without holding a map lock across `.await`.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core_old::{AsyncKeyedStreamExt, AsyncStreamExt};
    /// use asyncflow_state::state::Key;
    /// use futures::{executor::block_on, stream};
    ///
    /// let input = stream::iter(vec![1, 2]);
    /// let mapped = AsyncKeyedStreamExt::map(input.key_by(|item| item % 2), async |_key, item, mut state| {
    ///     state.put(Key::new("last"), item);
    ///     (state, item)
    /// });
    /// let items: Vec<_> = block_on(futures::StreamExt::collect(mapped.unkey()));
    ///
    /// assert_eq!(items, vec![1, 2]);
    /// ```
    fn map<F, Fut, O>(self, map: F) -> KeyedMap<Self, Self::Key, F, Fut, O>
    where
        F: FnMut(Self::Key, Self::Item, State) -> Fut,
        Fut: Future<Output = (State, O)>,
    {
        let states = self.keyed_states();
        KeyedMap::new(self, map, states)
    }

    /// Removes keys from the stream while preserving output order.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core_old::{AsyncKeyedStreamExt, AsyncStreamExt};
    /// use futures::{executor::block_on, stream};
    ///
    /// let input = stream::iter(vec![1, 2, 3]);
    /// let items: Vec<_> = block_on(futures::StreamExt::collect(
    ///     input.key_by(|item| item % 2).unkey(),
    /// ));
    ///
    /// assert_eq!(items, vec![1, 2, 3]);
    /// ```
    fn unkey(self) -> Unkey<Self> {
        Unkey::new(self)
    }
}

pin_project! {
    /// A stream that associates each item with its computed key.
    pub struct KeyBy<S, F, K> {
        #[pin]
        stream: S,
        getter: F,
        states: Arc<DashMap<K, State>>,
    }
}

impl<S, F, K> KeyBy<S, F, K>
where
    K: Eq + Hash,
{
    fn new(stream: S, getter: F) -> Self {
        Self {
            stream,
            getter,
            states: Arc::new(DashMap::new()),
        }
    }
}

impl<S, F, K> Stream for KeyBy<S, F, K>
where
    S: Stream,
    F: FnMut(&S::Item) -> K,
    K: Eq + Hash + Clone + Send + Sync + 'static,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.poll_keyed(cx) {
            Poll::Ready(Some((_key, item))) => Poll::Ready(Some(item)),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S, F, K> AsyncKeyedStreamExt for KeyBy<S, F, K>
where
    S: Stream,
    F: FnMut(&S::Item) -> K,
    K: Eq + Hash + Clone + Send + Sync + 'static,
{
    type Key = K;

    fn keyed_states(&self) -> Arc<DashMap<Self::Key, State>> {
        self.states.clone()
    }

    fn poll_keyed(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(Self::Key, Self::Item)>> {
        let this = self.project();
        let item = match ready!(this.stream.poll_next(cx)) {
            Some(item) => item,
            None => return Poll::Ready(None),
        };
        let key = (this.getter)(&item);

        Poll::Ready(Some((key, item)))
    }
}

pin_project! {
    /// A stream that applies an async mapper with per-key state.
    pub struct KeyedMap<S, K, F, Fut, O> {
        #[pin]
        stream: S,
        map: F,
        states: Arc<DashMap<K, State>>,
        #[pin]
        future: Option<Fut>,
        key: Option<K>,
        output: PhantomData<fn() -> O>,
    }
}

impl<S, K, F, Fut, O> KeyedMap<S, K, F, Fut, O>
where
    S: AsyncKeyedStreamExt<Key = K>,
    K: Eq + Hash + Clone + Send + Sync + 'static,
    F: FnMut(K, S::Item, State) -> Fut,
    Fut: Future<Output = (State, O)>,
{
    fn new(stream: S, map: F, states: Arc<DashMap<K, State>>) -> Self {
        Self {
            stream,
            map,
            states,
            future: None,
            key: None,
            output: PhantomData,
        }
    }
}

impl<S, K, F, Fut, O> Stream for KeyedMap<S, K, F, Fut, O>
where
    S: AsyncKeyedStreamExt<Key = K>,
    K: Eq + Hash + Clone + Send + Sync + 'static,
    F: FnMut(K, S::Item, State) -> Fut,
    Fut: Future<Output = (State, O)>,
{
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.poll_keyed(cx) {
            Poll::Ready(Some((_key, item))) => Poll::Ready(Some(item)),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S, K, F, Fut, O> AsyncKeyedStreamExt for KeyedMap<S, K, F, Fut, O>
where
    S: AsyncKeyedStreamExt<Key = K>,
    K: Eq + Hash + Clone + Send + Sync + 'static,
    F: FnMut(K, S::Item, State) -> Fut,
    Fut: Future<Output = (State, O)>,
{
    type Key = K;

    fn keyed_states(&self) -> Arc<DashMap<Self::Key, State>> {
        self.states.clone()
    }

    fn poll_keyed(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(Self::Key, Self::Item)>> {
        let mut this = self.project();

        loop {
            if let Some(future) = this.future.as_mut().as_pin_mut() {
                let (state, output) = match future.poll(cx) {
                    Poll::Ready(output) => output,
                    Poll::Pending => return Poll::Pending,
                };
                let key = this.key.take().expect("mapped future has a key");
                drop(this.states.insert(key.clone(), state));
                this.future.set(None);
                return Poll::Ready(Some((key, output)));
            }

            let (key, item) = match ready!(this.stream.as_mut().poll_keyed(cx)) {
                Some(item) => item,
                None => return Poll::Ready(None),
            };
            let state = this
                .states
                .remove(&key)
                .map_or_else(State::new, |(_, state)| state);
            let future = (this.map)(key.clone(), item, state);
            *this.key = Some(key);
            this.future.set(Some(future));
        }
    }
}

pin_project! {
    /// A stream with its keys removed.
    pub struct Unkey<S> {
        #[pin]
        stream: S,
    }
}

impl<S> Unkey<S> {
    fn new(stream: S) -> Self {
        Self { stream }
    }
}

impl<S> Stream for Unkey<S>
where
    S: AsyncKeyedStreamExt,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        match ready!(this.stream.as_mut().poll_keyed(cx)) {
            Some((_key, item)) => Poll::Ready(Some(item)),
            None => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use asyncflow_state::state::{Key, State};
    use futures::{StreamExt, executor::block_on, stream};

    use super::*;

    #[test]
    fn test_map() {
        block_on(async {
            let stream = stream::iter(vec![1, 2, 3, 4]);
            let keyed = stream.key_by(|item| item % 2);
            let mapped = AsyncKeyedStreamExt::map(keyed, async |_key, item, mut state: State| {
                static SUM: Key<i32> = Key::new("sum");

                let current = state.get(SUM).unwrap().copied();
                let Some(current) = current else {
                    state.put(SUM, item);
                    return (state, item);
                };

                let new = current + item;
                state.put(SUM, new);
                (state, new)
            });
            let items: Vec<_> = mapped.unkey().collect().await;

            assert_eq!(items, vec![1, 2, 4, 6]);
        });
    }

    #[derive(Debug, PartialEq)]
    struct KeyTotal {
        key: i32,
        total: i32,
    }

    #[test]
    fn each_key_keeps_its_own_state() {
        block_on(async {
            let stream = stream::iter(vec![1, 2, 3, 4]);
            let keyed = stream.key_by(|item| item % 2);
            let mapped = AsyncKeyedStreamExt::map(keyed, async |key, item, mut state: State| {
                static SUM: Key<i32> = Key::new("sum");

                let total = state.get(SUM).unwrap().copied().unwrap_or(0) + item;
                state.put(SUM, total);
                (state, KeyTotal { key, total })
            });
            let items: Vec<_> = mapped.unkey().collect().await;

            assert_eq!(
                items,
                vec![
                    KeyTotal { key: 1, total: 1 },
                    KeyTotal { key: 0, total: 2 },
                    KeyTotal { key: 1, total: 4 },
                    KeyTotal { key: 0, total: 6 },
                ]
            );
        });
    }
}
