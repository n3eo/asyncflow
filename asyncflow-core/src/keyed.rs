use std::{
    collections::HashMap,
    hash::Hash,
    ops::AsyncFnMut,
    pin::Pin,
    task::{Context, Poll},
};

use asyncflow_state::state::StateStore;
use futures::{Stream, StreamExt, stream};

/// A value together with the key that determines its partition and state.
///
/// # Examples
///
/// ```
/// use asyncflow_core::Keyed;
///
/// let item = Keyed {
///     key: "odd",
///     value: 3,
/// };
///
/// assert_eq!(item.key, "odd");
/// assert_eq!(item.value, 3);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Keyed<K, V> {
    /// The partition and state affinity key.
    pub key: K,
    /// The wrapped stream value.
    pub value: V,
}

/// A stream of [`Keyed`] items whose inherent methods are the keyed operators.
///
/// Wraps any `S: Stream<Item = Keyed<K, V>>`; create one with
/// [`KeyByExt::key_by`] or [`KeyedStream::new`]. The inherent methods `map`,
/// `filter`, `inspect`, `filter_map`, and `unkey` hand each item's per-key
/// state to their closures and take precedence over the same-named
/// [`futures::StreamExt`] methods during method resolution: keyed pipelines
/// need no fully qualified syntax even with `StreamExt` imported. Reaching the
/// plain `StreamExt` versions on a `KeyedStream` (for example to map whole
/// [`Keyed`] items) requires fully qualified syntax such as
/// `StreamExt::map(stream, f)`.
///
/// Every stateful operation selects its own `StateStore + Default` backend
/// `B` as a method generic and owns its own per-key state map, created inside
/// the operator: state starts empty for every operator, is not shared between
/// chained operators, and is dropped when the stream ends. A closure that does
/// not need state simply ignores the parameter. Rust cannot infer a backend
/// from an ignored state parameter, so callers select it explicitly, for
/// example `.map::<HashMapState, _, _>(...)`.
///
/// Each operator returns a new `KeyedStream`, so chained calls keep the
/// inherent method syntax. [`KeyedStream::unkey`] exits the keyed contract and
/// returns a plain stream. State ownership beyond the per-operator map remains
/// under design review.
///
/// [`PartitionedStream`](crate::PartitionedStream) mirrors these operator
/// names and the item contract for task-partitioned streams, but without state
/// access: owned mutable per-key state is supported here, on sequential keyed
/// streams. Stateful processing on parallel streams is deferred because
/// per-worker state must be injected when the pipeline is constructed;
/// wrapping a running parallel stream cannot add state to its partition
/// workers.
pub struct KeyedStream<S> {
    source: S,
}

impl<S> KeyedStream<S> {
    /// Wraps an existing stream of [`Keyed`] items, enabling the inherent
    /// keyed operators on it.
    pub fn new(source: S) -> Self {
        Self { source }
    }
}

impl<S, K, V> Stream for KeyedStream<S>
where
    S: Stream<Item = Keyed<K, V>>,
{
    type Item = Keyed<K, V>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // SAFETY: `source` is the only field, so the structural pin projection
        // to it is sound.
        unsafe { self.map_unchecked_mut(|this| &mut this.source) }.poll_next(cx)
    }
}

/// Adds explicit keys to an otherwise unkeyed stream.
pub trait KeyByExt: Stream + Sized {
    /// Associates each item with a key while retaining the item as the value,
    /// wrapping the result in a [`KeyedStream`].
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core::{KeyByExt, Keyed};
    /// use asyncflow_core::futures::{StreamExt, executor::block_on, stream};
    ///
    /// let output = block_on(async {
    ///     stream::iter([1, 2, 3])
    ///         .key_by(|value| value % 2)
    ///         .collect::<Vec<_>>()
    ///         .await
    /// });
    ///
    /// assert_eq!(
    ///     output,
    ///     vec![
    ///         Keyed { key: 1, value: 1 },
    ///         Keyed { key: 0, value: 2 },
    ///         Keyed { key: 1, value: 3 },
    ///     ]
    /// );
    /// ```
    fn key_by<K, F>(self, mut getter: F) -> KeyedStream<impl Stream<Item = Keyed<K, Self::Item>>>
    where
        F: FnMut(&Self::Item) -> K,
    {
        KeyedStream::new(StreamExt::map(self, move |value| {
            let key = getter(&value);
            Keyed { key, value }
        }))
    }
}

impl<S: Stream> KeyByExt for S {}

impl<S, K, V> KeyedStream<S>
where
    S: Stream<Item = Keyed<K, V>>,
    K: Eq + Hash + Clone,
{
    /// Maps each value while preserving its key.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core::{KeyByExt, Keyed};
    /// use asyncflow_core::futures::{StreamExt, executor::block_on, stream};
    /// use asyncflow_state::state::{HashMapState, StateStore};
    ///
    /// let output = block_on(async {
    ///     stream::iter([1, 2, 3])
    ///         .key_by(|value| value % 2)
    ///         .map::<HashMapState, _, _>(async |_key, value, state| {
    ///             let seen: u32 = StateStore::get(state, "seen").await.unwrap().unwrap_or(0);
    ///             StateStore::put(state, "seen", seen + 1).await.unwrap();
    ///             value * 10 + seen as i32
    ///         })
    ///         .collect::<Vec<_>>()
    ///         .await
    /// });
    ///
    /// assert_eq!(
    ///     output,
    ///     vec![
    ///         Keyed { key: 1, value: 10 },
    ///         Keyed { key: 0, value: 20 },
    ///         Keyed { key: 1, value: 31 },
    ///     ]
    /// );
    /// ```
    pub fn map<B, F, O>(self, map: F) -> KeyedStream<impl Stream<Item = Keyed<K, O>>>
    where
        B: StateStore + Default,
        F: AsyncFnMut(&K, V, &mut B) -> O,
    {
        KeyedStream::new(stream::unfold(
            (Box::pin(self.source), HashMap::<K, B>::new(), map),
            |(mut stream, mut states, mut map)| async move {
                let Keyed { key, value } = stream.next().await?;
                let mut state = states.remove(&key).unwrap_or_default();
                let output = map(&key, value, &mut state).await;
                states.insert(key.clone(), state);
                Some((Keyed { key, value: output }, (stream, states, map)))
            },
        ))
    }

    /// Retains keyed items for which `predicate` returns `true`.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core::{KeyByExt, Keyed};
    /// use asyncflow_core::futures::{StreamExt, executor::block_on, stream};
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let output = block_on(async {
    ///     stream::iter([1, 2, 3])
    ///         .key_by(|value| value % 2)
    ///         .filter::<HashMapState, _>(async |_key, value, _state| *value > 1)
    ///         .collect::<Vec<_>>()
    ///         .await
    /// });
    ///
    /// assert_eq!(
    ///     output,
    ///     vec![Keyed { key: 0, value: 2 }, Keyed { key: 1, value: 3 }]
    /// );
    /// ```
    pub fn filter<B, F>(self, predicate: F) -> KeyedStream<impl Stream<Item = Keyed<K, V>>>
    where
        B: StateStore + Default,
        F: AsyncFnMut(&K, &V, &mut B) -> bool,
    {
        KeyedStream::new(stream::unfold(
            (Box::pin(self.source), HashMap::<K, B>::new(), predicate),
            |(mut stream, mut states, mut predicate)| async move {
                loop {
                    let Keyed { key, value } = stream.next().await?;
                    let mut state = states.remove(&key).unwrap_or_default();
                    let keep = predicate(&key, &value, &mut state).await;
                    states.insert(key.clone(), state);
                    if keep {
                        break Some((Keyed { key, value }, (stream, states, predicate)));
                    }
                }
            },
        ))
    }

    /// Calls `inspect` with each key, value, and state, yielding the unchanged
    /// item.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core::{KeyByExt, Keyed};
    /// use asyncflow_core::futures::{StreamExt, executor::block_on, stream};
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let output = block_on(async {
    ///     stream::iter([1, 2, 3])
    ///         .key_by(|value| value % 2)
    ///         .inspect::<HashMapState, _>(async |key, value, _state| println!("{key}: {value}"))
    ///         .collect::<Vec<_>>()
    ///         .await
    /// });
    ///
    /// assert_eq!(
    ///     output,
    ///     vec![
    ///         Keyed { key: 1, value: 1 },
    ///         Keyed { key: 0, value: 2 },
    ///         Keyed { key: 1, value: 3 },
    ///     ]
    /// );
    /// ```
    pub fn inspect<B, F>(self, inspect: F) -> KeyedStream<impl Stream<Item = Keyed<K, V>>>
    where
        B: StateStore + Default,
        F: AsyncFnMut(&K, &V, &mut B) -> (),
    {
        KeyedStream::new(stream::unfold(
            (Box::pin(self.source), HashMap::<K, B>::new(), inspect),
            |(mut stream, mut states, mut inspect)| async move {
                let Keyed { key, value } = stream.next().await?;
                let mut state = states.remove(&key).unwrap_or_default();
                inspect(&key, &value, &mut state).await;
                states.insert(key.clone(), state);
                Some((Keyed { key, value }, (stream, states, inspect)))
            },
        ))
    }

    /// Maps keyed values and retains only outputs wrapped in `Some`.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core::{KeyByExt, Keyed};
    /// use asyncflow_core::futures::{StreamExt, executor::block_on, stream};
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let output = block_on(async {
    ///     stream::iter([1, 2, 3])
    ///         .key_by(|value| value % 2)
    ///         .filter_map::<HashMapState, _, _>(async |_key, value, _state| {
    ///             (value > 1).then_some(value * 2)
    ///         })
    ///         .collect::<Vec<_>>()
    ///         .await
    /// });
    ///
    /// assert_eq!(
    ///     output,
    ///     vec![Keyed { key: 0, value: 4 }, Keyed { key: 1, value: 6 }]
    /// );
    /// ```
    pub fn filter_map<B, F, O>(self, map: F) -> KeyedStream<impl Stream<Item = Keyed<K, O>>>
    where
        B: StateStore + Default,
        F: AsyncFnMut(&K, V, &mut B) -> Option<O>,
    {
        KeyedStream::new(stream::unfold(
            (Box::pin(self.source), HashMap::<K, B>::new(), map),
            |(mut stream, mut states, mut map)| async move {
                loop {
                    let Keyed { key, value } = stream.next().await?;
                    let mut state = states.remove(&key).unwrap_or_default();
                    let output = map(&key, value, &mut state).await;
                    states.insert(key.clone(), state);
                    if let Some(output) = output {
                        break Some((Keyed { key, value: output }, (stream, states, map)));
                    }
                }
            },
        ))
    }

    /// Removes keys while mapping each value with its key's state.
    ///
    /// Per-key state is retained across items of the same key until the stream
    /// ends, then dropped together with the state map. The output is a plain
    /// stream of values: without keys the keyed contract no longer applies.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core::KeyByExt;
    /// use asyncflow_core::futures::{StreamExt, executor::block_on, stream};
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let output = block_on(async {
    ///     stream::iter([1, 2, 3])
    ///         .key_by(|value| value % 2)
    ///         .unkey::<HashMapState, _>(async |_key, value, _state| value * 2)
    ///         .collect::<Vec<_>>()
    ///         .await
    /// });
    ///
    /// assert_eq!(output, vec![2, 4, 6]);
    /// ```
    pub fn unkey<B, F>(self, map: F) -> impl Stream<Item = V>
    where
        B: StateStore + Default,
        F: AsyncFnMut(&K, V, &mut B) -> V,
    {
        stream::unfold(
            (Box::pin(self.source), HashMap::<K, B>::new(), map),
            |(mut stream, mut states, mut map)| async move {
                let Keyed { key, value } = stream.next().await?;
                let mut state = states.remove(&key).unwrap_or_default();
                let output = map(&key, value, &mut state).await;
                states.insert(key.clone(), state);
                Some((output, (stream, states, map)))
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use asyncflow_state::state::{
        HashMapState, Key, StateGetError, StateLoadError, StatePutError, StateSaveError, StateStore,
    };
    use futures::{StreamExt, executor::block_on, stream};

    use super::{KeyByExt, Keyed, KeyedStream};

    /// A test backend that discards writes and reports every key as missing.
    #[derive(Default)]
    struct NullBackend;

    impl StateStore for NullBackend {
        type Error = Infallible;

        async fn get<T>(
            &self,
            _key: impl Into<Key<T>>,
        ) -> Result<Option<T>, StateGetError<Self::Error>>
        where
            T: Clone + Send + Sync + 'static,
        {
            Ok(None)
        }

        async fn put<T>(
            &mut self,
            _key: impl Into<Key<T>>,
            _value: T,
        ) -> Result<(), StatePutError<Self::Error>>
        where
            T: Send + Sync + 'static,
        {
            Ok(())
        }

        async fn save(&self) -> Result<(), StateSaveError<Self::Error>> {
            Ok(())
        }

        async fn load(&mut self) -> Result<(), StateLoadError<Self::Error>> {
            Ok(())
        }
    }

    #[test]
    fn backend_is_selected_per_stateful_operation() {
        block_on(async {
            let output = stream::iter([1, 2, 3])
                .key_by(|value| value % 2)
                .map::<NullBackend, _, _>(async |_key, value, state| {
                    let seen: u32 = StateStore::get(state, "seen").await.unwrap().unwrap_or(0);
                    StateStore::put(state, "seen", seen + 1).await.unwrap();
                    value * 10 + seen as i32
                })
                .map::<HashMapState, _, _>(async |_key, value, state| {
                    let seen: u32 = StateStore::get(state, "seen").await.unwrap().unwrap_or(0);
                    StateStore::put(state, "seen", seen + 1).await.unwrap();
                    value + seen as i32
                })
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                output,
                vec![
                    Keyed { key: 1, value: 10 },
                    Keyed { key: 0, value: 20 },
                    Keyed { key: 1, value: 31 },
                ]
            );
        });
    }

    #[test]
    fn key_by_assigns_keys() {
        block_on(async {
            let output = stream::iter([1, 2, 3])
                .key_by(|value| value % 2)
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                output,
                vec![
                    Keyed { key: 1, value: 1 },
                    Keyed { key: 0, value: 2 },
                    Keyed { key: 1, value: 3 },
                ]
            );
        });
    }

    #[test]
    fn keyed_stream_new_wraps_any_keyed_stream() {
        block_on(async {
            let wrapped = KeyedStream::new(stream::iter([1, 2, 3]).map(|value| Keyed {
                key: value % 2,
                value,
            }));
            let output = wrapped
                .map::<HashMapState, _, _>(async |_key, value, _state| value * 2)
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                output,
                vec![
                    Keyed { key: 1, value: 2 },
                    Keyed { key: 0, value: 4 },
                    Keyed { key: 1, value: 6 },
                ]
            );
        });
    }

    #[test]
    fn map_accumulates_owned_state_per_key() {
        block_on(async {
            let output = stream::iter([1, 2, 3])
                .key_by(|value| value % 2)
                .map::<HashMapState, _, _>(async |_key, value, state| {
                    let seen: u32 = StateStore::get(state, "seen").await.unwrap().unwrap_or(0);
                    StateStore::put(state, "seen", seen + 1).await.unwrap();
                    value * 10 + seen as i32
                })
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                output,
                vec![
                    Keyed { key: 1, value: 10 },
                    Keyed { key: 0, value: 20 },
                    Keyed { key: 1, value: 31 },
                ]
            );
        });
    }

    #[test]
    fn filter_skips_items_without_ending_the_stream() {
        block_on(async {
            let output = stream::iter([1, 2, 3, 4])
                .key_by(|value| value % 2)
                .filter::<HashMapState, _>(async |_key, value, state| {
                    let seen: u32 = StateStore::get(state, "seen").await.unwrap().unwrap_or(0);
                    StateStore::put(state, "seen", seen + 1).await.unwrap();
                    *value > 1 && seen > 0
                })
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                output,
                vec![Keyed { key: 1, value: 3 }, Keyed { key: 0, value: 4 }]
            );
        });
    }

    #[test]
    fn inspect_passes_items_through() {
        block_on(async {
            let output = stream::iter([1, 2, 3])
                .key_by(|value| value % 2)
                .inspect::<HashMapState, _>(async |_key, _value, state| {
                    let seen: u32 = StateStore::get(state, "seen").await.unwrap().unwrap_or(0);
                    StateStore::put(state, "seen", seen + 1).await.unwrap();
                })
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                output,
                vec![
                    Keyed { key: 1, value: 1 },
                    Keyed { key: 0, value: 2 },
                    Keyed { key: 1, value: 3 },
                ]
            );
        });
    }

    #[test]
    fn filter_map_retains_only_some_outputs() {
        block_on(async {
            let output = stream::iter([1, 2, 3])
                .key_by(|value| value % 2)
                .filter_map::<HashMapState, _, _>(async |_key, value, _state| {
                    (value > 1).then_some(value * 2)
                })
                .collect::<Vec<_>>()
                .await;

            assert_eq!(
                output,
                vec![Keyed { key: 0, value: 4 }, Keyed { key: 1, value: 6 }]
            );
        });
    }

    #[test]
    fn unkey_removes_keys_and_maps_values() {
        block_on(async {
            let output = stream::iter([1, 2, 3])
                .key_by(|value| value % 2)
                .unkey::<HashMapState, _>(async |_key, value, _state| value * 2)
                .collect::<Vec<_>>()
                .await;

            assert_eq!(output, vec![2, 4, 6]);
        });
    }
}
