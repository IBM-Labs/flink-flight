# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Changed
- Removed the unused `flight_server.generic_options` and `flight_server.write_size_limit_bytes` options.
- The source and sink now fail at planning time with a `ValidationException` when no descriptor or query option is set.

### Fixed
- `FlightSink` now surfaces server errors from `DoPut` (they were previously lost) and aborts the stream if closed before end of input.
- `FlightSourceSplit.equals`/`hashCode` now include the ticket.
- `grpc+tls://` / `grpcs://` URLs now enable TLS on the source and sink.
- `FlightSourceReader` now uses the configured TLS settings when reading splits.
- Pre-1970 timestamps are converted correctly.
- `flight_query` now emits external Java types (`BigDecimal`, `LocalDate`, `LocalTime`, `LocalDateTime`, `Instant`) in its `Row` output.

[unreleased]: https://github.com/IBM-Labs/flink-flight/commits/main
