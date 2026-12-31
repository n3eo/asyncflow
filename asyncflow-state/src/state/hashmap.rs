//! Hashmap-based [`StateStore`] backend.
//!
//! [`HashMapState`] stores type-erased values in an owned [`HashMap`]. It
//! implements [`StateStore`] directly: `get` and `put` operate on the owned
//! map. The backend keeps all values in memory and has no persistence, so
//! `save` and `load` are no-ops that return `Ok(())` without doing any work.
//!
//! The inherent [`HashMapState::get`] and [`HashMapState::put`] methods take
//! precedence over the trait methods in method-call syntax. Call the trait
//! methods with fully qualified syntax, for example
//! `StateStore::get(&state, key).await`.
//!
//! # Examples
//!
//! ```
//! use asyncflow_state::state::{HashMapState, Key, StateStore};
//!
//! static COUNT: Key<u32> = Key::new("count");
//!
//! # futures::executor::block_on(async {
//! let mut state = HashMapState::new();
//! StateStore::put(&mut state, COUNT, 42).await.unwrap();
//!
//! assert_eq!(StateStore::get(&state, COUNT).await.unwrap(), Some(42));
//!
//! // save and load are lightweight no-ops for this backend.
//! StateStore::save(&state).await.unwrap();
//! StateStore::load(&mut state).await.unwrap();
//! # });
//! ```

use std::{collections::HashMap, convert::Infallible};

use super::{
    GetError, Key, PopError, StateGetError, StateLoadError, StatePutError, StateSaveError,
    StateStore, StateStoreError, StoredValue, WrongType,
};

/// An owned in-memory hashmap backend for type-erased state values.
///
/// When selected for a keyed operation, each key gets its own [`HashMapState`],
/// so no internal concurrent map or shared handle is needed. Stored values must
/// implement [`Send`] and [`Sync`].
///
/// # Examples
///
/// ```
/// use asyncflow_state::state::{HashMapState, Key};
///
/// static MESSAGE: Key<String> = Key::new("message");
///
/// let mut state = HashMapState::new();
/// state.put(MESSAGE, "hello".to_owned());
///
/// assert_eq!(state.get(MESSAGE).unwrap().map(String::as_str), Some("hello"));
/// ```
#[derive(Default)]
pub struct HashMapState {
    values: HashMap<&'static str, StoredValue>,
}

impl HashMapState {
    /// Creates an empty state map.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let state = HashMapState::new();
    ///
    /// assert!(state.is_empty());
    /// ```
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or replaces the value associated with `key`.
    ///
    /// The previous value, if any, is dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::{HashMapState, Key};
    ///
    /// static MESSAGE: Key<String> = Key::new("message");
    ///
    /// let mut state = HashMapState::new();
    /// state.put(MESSAGE, "hello".to_owned());
    /// state.put(MESSAGE, "goodbye".to_owned());
    ///
    /// assert_eq!(state.get(MESSAGE).unwrap().map(String::as_str), Some("goodbye"));
    /// ```
    pub fn put<T: Send + Sync + 'static>(&mut self, key: impl Into<Key<T>>, value: T) {
        let key = key.into();
        let _old = self.values.insert(key.0, StoredValue::new(value));
    }

    /// Returns a reference to the value associated with `key`.
    ///
    /// Returns `Ok(None)` if the key is absent. Returns [`GetError`] if the
    /// stored value has a different type than `T`.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let mut state = HashMapState::new();
    /// state.put("count", 42_u32);
    ///
    /// assert_eq!(state.get::<u32>("count").unwrap(), Some(&42));
    /// assert!(state.get::<String>("count").is_err());
    /// assert_eq!(state.get::<u32>("missing").unwrap(), None);
    /// ```
    pub fn get<T: 'static>(&self, key: impl Into<Key<T>>) -> Result<Option<&T>, GetError> {
        let key = key.into();
        let Some(stored) = self.values.get(key.0) else {
            return Ok(None);
        };

        match stored.value.downcast_ref::<T>() {
            Some(value) => Ok(Some(value)),
            None => Err(WrongType::new(&key, stored.type_name).into()),
        }
    }

    /// Removes and returns the value associated with `key`.
    ///
    /// Returns `Ok(None)` if the key is absent. If the stored value has a
    /// different type than `T`, returns [`PopError`] and restores the original
    /// value so the failed removal does not lose it.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let mut state = HashMapState::new();
    /// state.put("count", 42_u32);
    ///
    /// assert_eq!(state.pop::<u32>("count").unwrap(), Some(42));
    /// assert_eq!(state.pop::<u32>("count").unwrap(), None);
    /// ```
    pub fn pop<T: Send + Sync + 'static>(
        &mut self,
        key: impl Into<Key<T>>,
    ) -> Result<Option<T>, PopError> {
        let key = key.into();
        let Some(stored) = self.values.remove(key.0) else {
            return Ok(None);
        };
        let actual = stored.type_name;

        match stored.value.downcast::<T>() {
            Ok(value) => Ok(Some(*value)),
            Err(value) => {
                // Downcasting consumed the removed box, so restore it under its original key.
                drop(self.values.insert(
                    key.0,
                    StoredValue {
                        value,
                        type_name: actual,
                    },
                ));
                Err(WrongType::new(&key, actual).into())
            }
        }
    }

    /// Returns the number of values in the map.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let mut state = HashMapState::new();
    /// state.put("first", 1_u32);
    /// state.put("second", 2_u32);
    ///
    /// assert_eq!(state.len(), 2);
    /// ```
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if the map contains no values.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::HashMapState;
    ///
    /// let mut state = HashMapState::new();
    /// assert!(state.is_empty());
    ///
    /// state.put("count", 1_u32);
    /// assert!(!state.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

impl StateStore for HashMapState {
    /// The hashmap backend never produces a backend error: `get` only fails on
    /// type mismatches ([`StateStoreError::WrongType`]), and `save` and `load`
    /// are no-ops.
    type Error = Infallible;

    async fn get<T>(&self, key: impl Into<Key<T>>) -> Result<Option<T>, StateGetError<Self::Error>>
    where
        T: Clone + Send + Sync + 'static,
    {
        HashMapState::get(self, key)
            .map(|value| value.cloned())
            .map_err(|err| StateGetError::from(StateStoreError::WrongType(err)))
    }

    async fn put<T>(
        &mut self,
        key: impl Into<Key<T>>,
        value: T,
    ) -> Result<(), StatePutError<Self::Error>>
    where
        T: Send + Sync + 'static,
    {
        HashMapState::put(self, key, value);
        Ok(())
    }

    async fn save(&self) -> Result<(), StateSaveError<Self::Error>> {
        // TODO: Implement save and load
        Ok(())
    }

    async fn load(&mut self) -> Result<(), StateLoadError<Self::Error>> {
        // TODO: Implement save and load
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;

    use super::*;

    static COUNT: Key<u32> = Key::new("count");

    #[test]
    fn test_state_map() {
        let mut state = HashMapState::new();

        state.put::<String>("key", "value".to_owned());
        assert_eq!(state.len(), 1);

        assert_eq!(
            state.get::<String>("key").unwrap().map(String::as_str),
            Some("value")
        );

        let value_popped: Option<String> = state.pop::<String>("key").unwrap();
        assert_eq!("value".to_owned(), value_popped.unwrap());
        assert_eq!(state.len(), 0);
    }

    #[test]
    fn typed_key_gets_and_pops_value() {
        let mut state = HashMapState::new();
        state.put(COUNT, 42);

        assert_eq!(state.get(COUNT).unwrap(), Some(&42));
        assert_eq!(state.pop(COUNT).unwrap(), Some(42));
        assert!(state.is_empty());
    }

    #[test]
    fn missing_key_returns_none() {
        let state = HashMapState::new();

        assert_eq!(state.get::<u32>("missing").unwrap(), None);
    }

    #[test]
    fn wrong_type_does_not_remove_value() {
        static STRING_COUNT: Key<String> = Key::new("count");

        let mut state = HashMapState::new();
        state.put(COUNT, 42);

        let get_error = state.get(STRING_COUNT).unwrap_err();
        assert_eq!(
            get_error.to_string(),
            "wrong type for key `count`: looked for `alloc::string::String`, found `u32`"
        );
        assert!(state.pop(STRING_COUNT).is_err());
        assert_eq!(state.get(COUNT).unwrap(), Some(&42));
        assert_eq!(state.len(), 1);
    }

    #[test]
    fn put_then_get_returns_owned_value() {
        block_on(async {
            let mut state = HashMapState::new();
            StateStore::put(&mut state, COUNT, 42).await.unwrap();

            assert_eq!(StateStore::get(&state, COUNT).await.unwrap(), Some(42));
        });
    }

    #[test]
    fn get_missing_key_returns_none() {
        block_on(async {
            let state = HashMapState::new();

            assert_eq!(StateStore::get(&state, COUNT).await.unwrap(), None);
        });
    }

    #[test]
    fn get_wrong_type_returns_type_error() {
        block_on(async {
            static STRING_COUNT: Key<String> = Key::new("count");

            let mut state = HashMapState::new();
            StateStore::put(&mut state, COUNT, 42).await.unwrap();

            let err = StateStore::get(&state, STRING_COUNT).await.unwrap_err();
            assert_eq!(
                err.to_string(),
                "wrong type for key `count`: looked for `alloc::string::String`, found `u32`"
            );
        });
    }

    #[test]
    fn save_and_load_are_noops() {
        block_on(async {
            let mut state = HashMapState::new();
            StateStore::put(&mut state, COUNT, 42).await.unwrap();

            StateStore::save(&state).await.unwrap();
            StateStore::load(&mut state).await.unwrap();

            // The no-op save and load leave the in-memory values untouched.
            assert_eq!(StateStore::get(&state, COUNT).await.unwrap(), Some(42));
        });
    }
}
