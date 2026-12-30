use thiserror::Error;

/// An error produced by a stream-routing operation.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RoutingError {
    /// An output channel was dropped before it could receive an item.
    #[error("output {output} was dropped")]
    OutputDropped { output: usize },
}

impl RoutingError {
    /// Creates an error for a dropped output.
    pub(crate) fn output_dropped(output: usize) -> Self {
        Self::OutputDropped { output }
    }

    /// Returns the index of the output that was dropped.
    pub fn output(&self) -> usize {
        match self {
            Self::OutputDropped { output } => *output,
        }
    }
}
