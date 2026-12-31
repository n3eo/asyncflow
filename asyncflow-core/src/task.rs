use std::{error::Error, future::Future};

use thiserror::Error;

/// An error reported by a runtime task spawner or join handle.
#[derive(Debug, Error)]
pub enum TaskError<E> {
    /// The runtime adapter rejected the operation.
    #[error(transparent)]
    Backend(#[from] E),
    /// The task panicked.
    #[error("task panicked")]
    Panic,
    /// The task was cancelled.
    #[error("task cancelled")]
    Cancelled,
}

/// An error returned while submitting a task.
#[derive(Debug, Error)]
#[error(transparent)]
pub struct SpawnError<E>(#[from] TaskError<E>);

/// An error returned while joining a task.
#[derive(Debug, Error)]
#[error(transparent)]
pub struct JoinError<E>(#[from] TaskError<E>);

/// Abstracts runtime task submission without selecting an async runtime.
///
/// No runtime adapter is implemented in this design-review skeleton.
pub trait TaskSpawner {
    /// The runtime adapter's error type.
    type Error: Error;
    /// The future returned for a spawned task.
    type JoinHandle<T>: Future<Output = Result<T, JoinError<Self::Error>>>;

    /// Submits `Send` work that a runtime may execute on worker threads.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// // Runtime adapter implementations are pending review.
    /// ```
    fn spawn<F>(&self, future: F) -> Result<Self::JoinHandle<F::Output>, SpawnError<Self::Error>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;

    /// Submits potentially `!Send` work to a compatible local task context.
    ///
    /// This provides single-threaded concurrency, not thread parallelism.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// // Runtime adapter implementations are pending review.
    /// ```
    fn spawn_local<F>(
        &self,
        future: F,
    ) -> Result<Self::JoinHandle<F::Output>, SpawnError<Self::Error>>
    where
        F: Future + 'static,
        F::Output: 'static;
}
