//! Owned, type-erased state accessed through typed keys.
//!
//! Each [`State`] belongs to one key in a keyed stream. Values must implement
//! [`Send`] and [`Sync`] so the state can be stored in the keyed stream's map.
//!
//! # Examples
//!
//! ```
//! use asyncflow_state::state::{Key, State};
//!
//! static COUNT: Key<u32> = Key::new("count");
//!
//! let mut state = State::new();
//! state.put(COUNT, 42);
//!
//! assert_eq!(state.get(COUNT).unwrap(), Some(&42));
//! ```

mod key;

pub use key::Key;

use std::{
    any::{Any, type_name},
    collections::HashMap,
};

use thiserror::Error;

/// An owned collection of type-erased values.
///
/// A keyed stream gives each key its own [`State`], so no internal concurrent
/// map or shared handle is needed. Stored values must implement [`Send`] and
/// [`Sync`].
///
/// # Examples
///
/// ```
/// use asyncflow_state::state::{Key, State};
///
/// static MESSAGE: Key<String> = Key::new("message");
///
/// let mut state = State::new();
/// state.put(MESSAGE, "hello".to_owned());
///
/// assert_eq!(state.get(MESSAGE).unwrap().map(String::as_str), Some("hello"));
/// ```
#[derive(Default)]
pub struct State {
    values: HashMap<&'static str, StoredValue>,
}

/// An error produced while looking up a value with the wrong expected type.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("wrong type for key `{key}`: looked for `{expected}`, found `{actual}`")]
pub struct WrongType {
    key: &'static str,
    expected: &'static str,
    actual: &'static str,
}

impl WrongType {
    fn new<T: 'static>(key: &Key<T>, actual: &'static str) -> Self {
        Self {
            key: key.0,
            expected: type_name::<T>(),
            actual,
        }
    }
}

struct StoredValue {
    value: Box<dyn Any + Send + Sync>,
    type_name: &'static str,
}

impl StoredValue {
    fn new<T: Send + Sync + 'static>(value: T) -> Self {
        Self {
            value: Box::new(value),
            type_name: type_name::<T>(),
        }
    }
}

/// An error returned when a state lookup finds a value of the wrong type.
#[derive(Debug, Error)]
#[error(transparent)]
pub struct GetError(#[from] WrongType);

/// An error returned when removing a state value finds the wrong type.
#[derive(Debug, Error)]
#[error(transparent)]
pub struct PopError(#[from] WrongType);

impl State {
    /// Creates an empty state map.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::{Key, State};
    ///
    /// let mut state = State::new();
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
    /// use asyncflow_state::state::{Key, State};
    ///
    /// static MESSAGE: Key<String> = Key::new("message");
    ///
    /// let mut state = State::new();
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
    /// use asyncflow_state::state::State;
    ///
    /// let mut state = State::new();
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
    /// use asyncflow_state::state::State;
    ///
    /// let mut state = State::new();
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
    /// use asyncflow_state::state::State;
    ///
    /// let mut state = State::new();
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
    /// use asyncflow_state::state::State;
    ///
    /// let mut state = State::new();
    /// assert!(state.is_empty());
    ///
    /// state.put("count", 1_u32);
    /// assert!(!state.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static COUNT: Key<u32> = Key::new("count");

    #[test]
    fn test_state_map() {
        let mut state = State::new();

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
        let mut state = State::new();
        state.put(COUNT, 42);

        assert_eq!(state.get(COUNT).unwrap(), Some(&42));
        assert_eq!(state.pop(COUNT).unwrap(), Some(42));
        assert!(state.is_empty());
    }

    #[test]
    fn missing_key_returns_none() {
        let state = State::new();

        assert_eq!(state.get::<u32>("missing").unwrap(), None);
    }

    #[test]
    fn wrong_type_does_not_remove_value() {
        static STRING_COUNT: Key<String> = Key::new("count");

        let mut state = State::new();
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
}
