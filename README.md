# asyncflow

`asyncflow` provides runtime-independent tools for asynchronous streams: keyed mapping with independent in-memory state, stream duplication, hash-based splitting, round-robin merging, and event-timestamp wrappers.

The routing adapters use [`flume`](https://crates.io/crates/flume) channels and the [`futures`](https://crates.io/crates/futures) `Stream` trait. Routing does not spawn background tasks or require a particular async runtime.

> **Current execution limitation:** routed pipelines are driven by one task at a time. There is no built-in parallel mapper or background router in this version. See [Execution model and limitations](#execution-model-and-limitations) before designing a pipeline around multiple outputs.

## Workspace crates

| Crate | Directory | Purpose |
| --- | --- | --- |
| `asyncflow` | [`asyncflow-core/`](asyncflow-core/) | Stream extensions, keyed mapping, routing, merging, and event-time records |
| `asyncflow-state` | [`asyncflow-state/`](asyncflow-state/) | Owned, type-erased state accessed through typed keys |

The `asyncflow` crate uses Rust edition 2024 and requires Rust 1.88 or newer. The `asyncflow-state` crate requires Rust 1.85 or newer.

## First start

Create a new Rust binary project and add the published crates:

```bash
cargo new asyncflow-example
cd asyncflow-example
cargo add asyncflow@0.1.0
cargo add asyncflow-state@0.1.0
```

### 1. Run a keyed-stream example

Replace `src/main.rs` in the application with:

```rust
use asyncflow::{AsyncKeyedStreamExt, AsyncStreamExt, futures::{StreamExt, executor::block_on, stream}};
use asyncflow_state::state::Key;

static SUM: Key<i32> = Key::new("sum");

fn main() {
    let input = stream::iter([1, 2, 3, 4]);

    let mapped = AsyncKeyedStreamExt::map(
        input.key_by(|item| item % 2),
        |_key, item, mut state| async move {
            let total = state.get(SUM).unwrap().copied().unwrap_or(0) + item;
            state.put(SUM, total);
            (state, total)
        },
    );

    let totals = block_on(mapped.unkey().collect::<Vec<_>>());

    assert_eq!(totals, vec![1, 2, 4, 6]);
    println!("{totals:?}");
}
```

Run it with `cargo run`.

The output is:

```text
[1, 2, 4, 6]
```

`key_by` computes a key for every item. Each key has its own `State`, so the odd-keyed items accumulate `1 + 3` while the even-keyed items accumulate `2 + 4`. The mapper returns the state together with each output so the state can be stored for the key's next item.

## API overview

| API | What it does |
| --- | --- |
| `AsyncStreamExt::key_by` | Associates each source item with a computed key |
| `AsyncKeyedStreamExt::map` | Maps an item asynchronously with that key's owned `State` |
| `AsyncKeyedStreamExt::unkey` | Removes key information while preserving the stream items |
| `Duplicates::duplicates` | Clones every source item into `N` output streams |
| `Split::split` | Routes each item to `hash(key(item)) % N` |
| `Split::split_array` | The fixed-size-array form of `split` |
| `Merge::combine` | Polls channel-backed outputs round-robin into one stream |
| `WithEventTime` and `EventTimeRecord` | Associate a `u64` event timestamp with a value |
| `asyncflow_state::state::{Key, State}` | Provide typed access to owned per-key state |

A `ChannelStream<T>` yields `Result<T, RoutingError>`. This is different from a plain `Stream<Item = T>`: routing failures are explicit items, and normal source completion ends the stream with `None`.

## Keyed streams and state

`State` stores values behind typed `Key<T>` identifiers. Keys use static names, and lookups are checked at runtime so requesting the wrong value type returns an error instead of silently returning an invalid value.

```rust
use asyncflow_state::state::{Key, State};

static COUNT: Key<u32> = Key::new("count");

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut state = State::new();
    state.put(COUNT, 42_u32);

    assert_eq!(state.get(COUNT)?, Some(&42));
    assert_eq!(state.pop(COUNT)?, Some(42));
    assert!(state.get(COUNT)?.is_none());

    Ok(())
}
```

A missing key returns `Ok(None)`. A wrong-type lookup returns `GetError`; a wrong-type `pop` returns `PopError` and leaves the original value in place. Stored values must implement `Send + Sync + 'static`, and stream keys must implement `Eq + Hash + Clone + Send + Sync + 'static`.

State is owned by the keyed stream and is not persisted. It is suitable for per-key aggregation within one running pipeline, not for durable storage or shared state between processes. State is retained for a key until that keyed stream is dropped; there is currently no automatic idle-key cleanup.

## Routing examples

### Duplicate every item

`duplicates(2)` creates two outputs. Each output receives a clone of every source item. Combining the outputs interleaves them round-robin:

```rust
use asyncflow::{Duplicates, Merge, RoutingError, futures::{StreamExt, executor::block_on, stream}};

fn main() -> Result<(), RoutingError> {
    let outputs = stream::iter([1, 2, 3]).duplicates(2);

    let items = block_on(async {
        outputs
            .combine()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
    })?;

    assert_eq!(items, vec![1, 1, 2, 2, 3, 3]);
    println!("{items:?}");
    Ok(())
}
```

The outputs can also be consumed independently. Each source item requires `Clone` for duplication, and the source and items must be `'static`. Routing outputs share a single-threaded driver and are not `Send`.

### Split by a key

`split` uses the hash of the computed key to select one output. `split_array` is convenient when the output count is known at compile time:

```rust
use asyncflow::{ChannelStream, Merge, RoutingError, Split, futures::{StreamExt, executor::block_on, stream}};

fn main() -> Result<(), RoutingError> {
    let outputs: [ChannelStream<i32>; 2] =
        stream::iter([1, 2, 3, 4]).split_array(|item| item % 2);

    let items = block_on(async {
        Vec::from(outputs)
            .combine()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
    })?;

    let mut items = items;
    items.sort_unstable();
    assert_eq!(items, vec![1, 2, 3, 4]);
    println!("{items:?}");
    Ok(())
}
```

Splitting is hash-based, not round-robin. Equal keys select the same output for a given hasher and output count. Do not rely on a particular output number being stable across Rust versions or as an external partitioning contract.

Combining routed outputs does not reconstruct the original source order; it returns ready items in round-robin polling order.

### Merge channel streams

`Merge::combine` is implemented for iterables of `ChannelStream<T>`. It polls active streams round-robin, removes normally completed streams after their buffered items are drained, and forwards routing errors as `Err` items.

You can also convert an `asyncflow::flume::Receiver<T>` into a `ChannelStream<T>` with `ChannelStream::from(receiver)` when building a pipeline manually. The `flume` crate is re-exported, so no separate dependency is needed:

```rust
use asyncflow::{ChannelStream, Merge, flume, futures::{StreamExt, executor::block_on}};

let (sender, receiver) = flume::unbounded();
sender.send(42).unwrap();
drop(sender);

let values = block_on(
    vec![ChannelStream::from(receiver)]
        .combine()
        .collect::<Vec<_>>(),
)
.into_iter()
.collect::<Result<Vec<_>, _>>()
.unwrap();

assert_eq!(values, vec![42]);
```

## Event timestamps

Implement `WithEventTime` for your data, then convert it into an `EventTimeRecord`:

```rust
use asyncflow::{EventTimeRecord, WithEventTime, futures::{StreamExt, executor::block_on, stream}};

#[derive(Debug, PartialEq)]
struct Reading {
    value: i32,
    event_time: u64,
}

impl WithEventTime for Reading {
    fn get_event_time(&self) -> u64 {
        self.event_time
    }
}

fn main() {
    let records = block_on(
        stream::iter([
            Reading { value: 10, event_time: 100 },
            Reading { value: 20, event_time: 200 },
        ])
        .map(EventTimeRecord::from)
        .collect::<Vec<_>>(),
    );

    assert_eq!(records[0].get_event_time(), 100);
    assert_eq!(records[0].value, 10);
    assert_eq!(records[1].get_event_time(), 200);
    println!("{records:?}");
}
```

`EventTimeRecord` provides shared and mutable access to the wrapped value through `Deref` and `DerefMut`, plus `get_ref`, `get_mut`, `into_inner`, and `into_parts`.

> **Planned use:** event timestamps are intended to support future stream-time processing. Version `0.1.0` only stores timestamps; it does not provide clocks, timers, watermarks, windows, event reordering, or late-event handling.

## Architecture

Each routing adapter owns one pinned source and one shared driver. Polling an output polls that driver before receiving from the output's channel. The channels buffer routed items so outputs can be consumed by the same task.

### Duplication

![Duplication routes one source item to every output channel](asyncflow-core/src/stream_routing/duplicates.svg)

### Hash-based splitting

![Splitting routes each item to one hash-selected output](asyncflow-core/src/stream_routing/split.svg)

### Round-robin merging

![Combining polls active output streams round-robin](asyncflow-core/src/stream_routing/combine.svg)

## Execution model and limitations

### Single-task execution

The current routing implementation has these important constraints:

- **No background tasks:** `duplicates`, `split`, and `combine` do not spawn tasks. The source is polled only when one of its outputs or a combined stream is polled. If nobody polls an output, the source does not advance.
- **One shared driver:** all outputs of one `duplicates` or `split` call share a single `Rc<RefCell<_>>` driver. These adapters are intentionally single-threaded. Do not move their outputs between threads or spawn them as independent tasks.
- **Sequential keyed mapping:** `AsyncKeyedStreamExt::map` keeps one mapper future at a time and waits for it before polling the next source item. It does not currently provide per-key concurrency or parallel mapping.
- **Consumer-driven polling:** use `asyncflow::futures::executor::block_on`, another executor, or an async runtime to poll the streams. The library itself does not choose a runtime.

For concurrent work, create independent streams and manage their tasks or futures yourself. Routed outputs from one adapter are not `Send` because of their shared single-threaded driver.

### Unbounded buffering and backpressure

Every routing output uses an **unbounded** `flume` channel. There is no built-in backpressure or buffer limit. If one output is slow or is not polled while another output drives the source, items for the idle output can accumulate and increase memory usage.

Keep consumers active, and add application-level limits or bounded-channel adapters if your workload needs backpressure.

### Errors and completion

- A dropped output produces `RoutingError::OutputDropped { output }` with the output index. Handle the `Result` items instead of assuming routing cannot fail.
- Normal source completion produces `None`; it is not an error.
- `duplicates(0)` and `split(..., 0)` create no outputs. Combining those empty output collections produces an empty stream and the source is discarded.

### State and event-time scope

State is in memory and local to a keyed stream. There is no persistence, distributed state, or CRDT support yet. Event-time records do not reorder items or provide stream-time processing by themselves.

CRDT-backed state remains planned work.

## Development

Clone the repository and run the workspace tests:

```bash
git clone https://github.com/n3eo/asyncflow.git
cd asyncflow
cargo test --workspace
```

From the repository root:

```bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets
```

## License

The project is licensed under [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0.txt).
