//! Owned, type-erased state accessed through typed keys.
//!
//! [`HashMapState`] is the in-memory hashmap backend. Each keyed operation can
//! select its own [`StateStore`] backend; stored values must implement [`Send`]
//! and [`Sync`].
//!
//! # Examples
//!
//! ```
//! use asyncflow_state::state::{HashMapState, Key};
//!
//! static COUNT: Key<u32> = Key::new("count");
//!
//! let mut state = HashMapState::new();
//! state.put(COUNT, 42);
//!
//! assert_eq!(state.get(COUNT).unwrap(), Some(&42));
//! ```

mod hashmap;
mod key;
mod store;

pub use hashmap::HashMapState;
pub use key::Key;
pub use store::{
    StateGetError, StateLoadError, StatePutError, StateSaveError, StateStore, StateStoreError,
};

use std::any::type_name;

use thiserror::Error;

/// An error produced while looking up a value with the wrong expected type.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("wrong type for key `{key}`: looked for `{expected}`, found `{actual}`")]
pub struct WrongType {
    key: &'static str,
    expected: &'static str,
    actual: &'static str,
}

impl WrongType {
    pub(crate) fn new<T: 'static>(key: &Key<T>, actual: &'static str) -> Self {
        Self {
            key: key.0,
            expected: type_name::<T>(),
            actual,
        }
    }
}

pub(crate) struct StoredValue {
    pub(crate) value: Box<dyn std::any::Any + Send + Sync>,
    pub(crate) type_name: &'static str,
}

impl StoredValue {
    pub(crate) fn new<T: Send + Sync + 'static>(value: T) -> Self {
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
