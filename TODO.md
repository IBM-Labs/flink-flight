# TODO

## Correctness

- [ ] **Locality-aware split assignment** — `assignSplitsToSubtask` currently ignores `requesterHostname`. Use it to prefer splits whose `FlightSourceSplit.host` matches the requesting task-manager, reducing cross-node data transfer.
- [ ] **Handle endpoints with multiple locations** — `discoverSplits` only uses `epLocations.get(0)`. If the primary location is unreachable the reader will fail with no fallback. Retry across all advertised locations before giving up.
- [ ] **Validate disjoint endpoints** — add a warning (or assertion in test mode) when `getFlightInfo` returns endpoints with identical tickets, as that indicates a misbehaving server that will produce duplicate rows.
- [x] **Readers ignore TLS** — `FlightSourceReader.openSplit` always connects with `Location.forGrpcInsecure(...)`, so TLS settings are honoured during split discovery but not on task-manager reads. Carry the TLS options (or the `ConnectionConfig`) into the reader and build the client from them.

## Reliability

- [ ] **Split-level retry** — if `FlightSourceReader.openSplit` throws, the split is lost. Implement retry-with-backoff and only return the split to the enumerator via `addSplitsBack` after exhausting retries.
- [ ] **Returned splits go back to the failed reader** — `addSplitsBack` reassigns returned splits straight to the `subtaskId` they came from, which is usually the reader that just failed. Queue them and hand them to whichever reader next calls `handleSplitRequest`.
- [ ] **Checkpoint restore test** — `FlightEnumeratorState` serialization is implemented but has no test. Add a unit test that round-trips state through `FlightEnumeratorStateSerializer` and verifies restored splits are re-assigned correctly.

## Features

- [x] **Bounded mode end-to-end test** — add a test that spins up an in-process Arrow Flight server (using `FlightServer` from `flight-core`) serving a small static dataset, runs the connector in `BOUNDED` mode, and asserts exact row counts and values without needing an external server.
- [x] **Multi-endpoint parallel test** — extend the in-process server test to return 3 endpoints backed by distinct data partitions and verify that all rows are collected exactly once across all splits.
- [ ] **Command descriptor support** — `DESCRIPTOR_IS_COMMAND` / `DESCRIPTOR_COMMAND_B64` are wired through the factory but not exercised by any test. Add a test and document the base64 encoding step in the README.
- [ ] **Streaming / unbounded mode** _(partly done)_ — the README's "Streaming mode" section now has a worked `CONTINUOUS_UNBOUNDED` example. Still to do: explain how the server should signal end-of-stream (or that it never does).

## Code quality

- [ ] **`FlightSourceFactory` required options** — `DESCRIPTOR_PATH` and `DESCRIPTOR_COMMAND_B64` are both optional, but neither having one is a runtime error. Add validation in `createDynamicTableSource` that at least one descriptor option is set.
- [ ] **Resource leak in factory** — `FlightSourceFactory.createDynamicTableSource` creates a `RootAllocator` and `FlightClient.Builder` that are never closed. Move the non-serializable Arrow objects so they are not kept alive on the coordinator.
