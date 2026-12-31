# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Changed

- **Breaking:** removed `StreamOpsExt` and the public `ThenExt` trait.
  Unkeyed streams use `futures::StreamExt` directly (sync predicates wrap in
  `std::future::ready`); whole-stream transforms use
  `stream::once(async { .. }).flatten()`.
- **Breaking:** replaced the `KeyedItemExt` blanket trait with the
  `KeyedStream` wrapper newtype. `key_by` returns `KeyedStream`, whose
  inherent `map`/`filter`/`inspect`/`filter_map`/`unkey` methods inject
  per-key state and shadow the same-named `futures::StreamExt` methods, so
  keyed pipelines need no fully qualified syntax. Wrap arbitrary keyed
  streams with `KeyedStream::new`.
- **Breaking:** moved the `ParallelStream` operators to inherent methods on
  `PartitionedStream` (same shadowing) and deleted the `ParallelStream`
  trait; `IntoParallelStream::parallel` now returns `PartitionedStream`
  directly.

## 0.2.0 - 2026-12-28

### Added

- Facade re-exports for the `asyncflow-core` stream APIs.
- Shared workspace metadata for authors, license, repository, edition, and version.

## 0.1.0 - 2026-12-28

### Added

- Keyed asynchronous streams with independent, typed per-key state.
- Runtime-independent stream routing using `flume` channels.
- Stream duplication, hash-based splitting, and round-robin merging.
- Event-timestamp wrappers through `WithEventTime` and `EventTimeRecord`.
- Re-exports of `futures` and `flume` from `asyncflow` for stream and channel utilities.
- Usage and API documentation with keyed-stream, routing, channel-stream, and event-time examples.
- CI workflow for formatting, checks, Clippy, tests, dependency audits, MSRV, documentation, and approved crates.io publishing.
