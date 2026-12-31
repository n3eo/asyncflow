use std::{error::Error, future::Future};

use thiserror::Error;

use super::{GetError, Key};

/// An error produced by a state-store operation.
///
/// Backend implementations define their concrete error type. Lookup type
/// mismatches remain distinct from backend failures.
#[derive(Debug, Error)]
pub enum StateStoreError<E> {
    /// A typed lookup found a value of another type.
    #[error(transparent)]
    WrongType(#[from] GetError),
    /// The persistence or state backend failed.
    #[error(transparent)]
    Backend(E),
}

/// An error returned by [`StateStore::get`].
#[derive(Debug, Error)]
#[error(transparent)]
pub struct StateGetError<E>(#[from] StateStoreError<E>);

/// An error returned by [`StateStore::put`].
#[derive(Debug, Error)]
#[error(transparent)]
pub struct StatePutError<E>(#[from] StateStoreError<E>);

/// An error returned by [`StateStore::save`].
#[derive(Debug, Error)]
#[error(transparent)]
pub struct StateSaveError<E>(#[from] StateStoreError<E>);

/// An error returned by [`StateStore::load`].
#[derive(Debug, Error)]
#[error(transparent)]
pub struct StateLoadError<E>(#[from] StateStoreError<E>);

/// Provides typed state access and explicit backend-bound persistence.
///
/// Backends used by stateful keyed operations must also implement `Default`, so
/// each key can start with an empty store. `save` and `load` use the backend
/// configured by the implementation. They do not imply durable or distributed
/// guarantees.
///
/// The in-memory [`super::HashMapState`] map is the hashmap-based backend: `get` and
/// `put` operate on the owned map, while `save` and `load` succeed as no-ops
/// because the backend has no persistence.
///
/// # Examples
///
/// ```
/// use asyncflow_state::state::{Key, HashMapState, StateStore};
///
/// static COUNT: Key<u32> = Key::new("count");
///
/// # futures::executor::block_on(async {
/// let mut state = HashMapState::new();
/// StateStore::put(&mut state, COUNT, 42).await.unwrap();
///
/// assert_eq!(StateStore::get(&state, COUNT).await.unwrap(), Some(42));
/// # });
/// ```
pub trait StateStore {
    /// The backend error type.
    type Error: Error;

    /// Returns an owned copy of the value associated with `key`.
    ///
    /// Missing keys return `Ok(None)`. Returning an owned value requires
    /// `T: Clone`; this is intentionally different from `HashMapState::get`, which
    /// returns a reference.
    fn get<T>(
        &self,
        key: impl Into<Key<T>>,
    ) -> impl Future<Output = Result<Option<T>, StateGetError<Self::Error>>>
    where
        T: Clone + Send + Sync + 'static;

    /// Inserts or replaces the value associated with `key`.
    fn put<T>(
        &mut self,
        key: impl Into<Key<T>>,
        value: T,
    ) -> impl Future<Output = Result<(), StatePutError<Self::Error>>>
    where
        T: Send + Sync + 'static;

    /// Saves this store to its configured backend.
    ///
    /// Persistence is explicit and best-effort; errors are returned to the
    /// caller rather than ignored.
    fn save(&self) -> impl Future<Output = Result<(), StateSaveError<Self::Error>>>;

    /// Loads this store from its configured backend.
    fn load(&mut self) -> impl Future<Output = Result<(), StateLoadError<Self::Error>>>;
}
