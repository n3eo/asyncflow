//! Wrappers that associate data with its event timestamp.
//!
//! # Stream example
//!
//! ```
//! use asyncflow_core_old::{EventTimeRecord, WithEventTime};
//! use futures::{StreamExt, executor::block_on, stream};
//!
//! #[derive(Debug, PartialEq)]
//! struct Reading {
//!     value: i32,
//!     event_time: u64,
//! }
//!
//! impl WithEventTime for Reading {
//!     fn get_event_time(&self) -> u64 {
//!         self.event_time
//!     }
//! }
//!
//! let readings = stream::iter([
//!     Reading { value: 10, event_time: 100 },
//!     Reading { value: 20, event_time: 200 },
//! ]);
//!
//! let records = block_on(
//!     readings
//!         .map(EventTimeRecord::from)
//!         .inspect(|record| println!("event time: {}", record.get_event_time()))
//!         .collect::<Vec<_>>(),
//! );
//!
//! assert_eq!(records.len(), 2);
//! assert_eq!(records[0].get_event_time(), 100);
//! assert_eq!(records[1].get_event_time(), 200);
//! ```

use std::ops::{Deref, DerefMut};

/// A value together with its event timestamp.
///
/// Conversion captures the timestamp before the value is moved into the record.
///
/// # Examples
///
/// ```
/// use asyncflow_core_old::{EventTimeRecord, WithEventTime};
///
/// #[derive(Debug, PartialEq)]
/// struct Reading {
///     value: i32,
///     timestamp: u64,
/// }
///
/// impl WithEventTime for Reading {
///     fn get_event_time(&self) -> u64 {
///         self.timestamp
///     }
/// }
///
/// let reading = Reading { value: 42, timestamp: 100 };
/// let record: EventTimeRecord<_> = reading.into();
///
/// assert_eq!(record.get_event_time(), 100);
/// assert_eq!(record.value, 42);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventTimeRecord<T> {
    data: T,
    event_time: u64,
}

impl<T> EventTimeRecord<T> {
    /// Returns a shared reference to the wrapped value.
    pub fn get_ref(&self) -> &T {
        &self.data
    }

    /// Returns an exclusive reference to the wrapped value.
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.data
    }

    /// Consumes the record and returns the wrapped value.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncflow_core_old::{EventTimeRecord, WithEventTime};
    ///
    /// struct Timestamp(u64);
    ///
    /// impl WithEventTime for Timestamp {
    ///     fn get_event_time(&self) -> u64 {
    ///         self.0
    ///     }
    /// }
    ///
    /// let record: EventTimeRecord<_> = Timestamp(123).into();
    /// assert_eq!(record.into_inner().0, 123);
    /// ```
    pub fn into_inner(self) -> T {
        self.data
    }

    /// Consumes the record and returns the value and its event timestamp.
    pub fn into_parts(self) -> (T, u64) {
        (self.data, self.event_time)
    }
}

impl<T> WithEventTime for EventTimeRecord<T> {
    fn get_event_time(&self) -> u64 {
        self.event_time
    }
}

/// Provides the event timestamp associated with a value.
pub trait WithEventTime {
    /// Returns the value's event timestamp.
    fn get_event_time(&self) -> u64;
}

impl<T> From<T> for EventTimeRecord<T>
where
    T: WithEventTime,
{
    /// Moves a value into an event-time record, capturing its timestamp first.
    fn from(from: T) -> Self {
        let event_time = from.get_event_time();
        Self {
            data: from,
            event_time,
        }
    }
}

impl<T> Deref for EventTimeRecord<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl<T> DerefMut for EventTimeRecord<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.data
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    struct Data<'a> {
        name: &'a str,
        time: u64,
    }

    impl WithEventTime for Data<'_> {
        fn get_event_time(&self) -> u64 {
            self.time
        }
    }

    #[test]
    fn test_event_time() {
        let data = Data {
            name: "hello",
            time: 42,
        };
        let expected = Data {
            name: "hello",
            time: 42,
        };

        let record: EventTimeRecord<_> = data.into();

        assert_eq!(record.get_event_time(), 42);
        assert_eq!(record.name, "hello");
        assert_eq!(record.into_parts(), (expected, 42));
    }

    #[test]
    fn exposes_mutable_access_to_the_value() {
        #[derive(Debug, PartialEq)]
        struct Data {
            time: u64,
            value: i32,
        }

        impl WithEventTime for Data {
            fn get_event_time(&self) -> u64 {
                self.time
            }
        }

        let mut record: EventTimeRecord<_> = Data { time: 42, value: 1 }.into();
        record.value = 2;

        assert_eq!(record.into_inner(), Data { time: 42, value: 2 });
    }
}
