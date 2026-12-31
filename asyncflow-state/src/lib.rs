//! Owned, type-erased state for keyed async streams.
//!
//! [`state::HashMapState`] stores values behind [`state::Key`], which carries the
//! expected value type at compile time and performs checked downcasting on access.
//! Each key in a keyed stream owns an independent state backend;
//! `HashMapState` is the in-memory option.
//!
//! # Examples
//!
//! ```
//! use asyncflow_state::state::{Key, HashMapState};
//!
//! static COUNT: Key<u32> = Key::new("count");
//!
//! let mut state = HashMapState::new();
//! state.put(COUNT, 42);
//!
//! assert_eq!(state.get(COUNT).unwrap(), Some(&42));
//! assert_eq!(state.pop(COUNT).unwrap(), Some(42));
//! assert!(state.is_empty());
//! ```

pub mod state;
