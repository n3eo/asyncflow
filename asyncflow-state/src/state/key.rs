//! Typed keys used to access values in [`super::HashMapState`].

use std::marker::PhantomData;

/// A typed identifier for a value stored in a state backend such as
/// [`super::HashMapState`].
///
/// The type parameter is carried by [`PhantomData`], so the key does not own a
/// value of `T`. A key can also be created from a string; a lookup with a
/// different value type returns [`super::GetError`].
///
/// # Examples
///
/// ```
/// use asyncflow_state::state::{Key, HashMapState};
///
/// static COUNT: Key<u32> = Key::new("count");
/// let mut state = HashMapState::new();
/// state.put(COUNT, 42);
///
/// assert_eq!(state.get(COUNT).unwrap(), Some(&42));
/// ```
pub struct Key<T>(pub(super) &'static str, PhantomData<fn() -> T>);

impl<T> Copy for Key<T> {}

impl<T> Clone for Key<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: 'static> Key<T> {
    /// Creates a typed key with a static map name.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_state::state::{Key, HashMapState};
    ///
    /// let mut state = HashMapState::new();
    /// state.put(Key::new("answer"), 42_u32);
    ///
    /// assert_eq!(state.get::<u32>(Key::new("answer")).unwrap(), Some(&42));
    /// ```
    pub const fn new(name: &'static str) -> Self {
        Key(name, PhantomData)
    }
}

impl<T: 'static> From<&'static str> for Key<T> {
    fn from(name: &'static str) -> Self {
        Self::new(name)
    }
}
