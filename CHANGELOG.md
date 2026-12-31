# Changelog

Each version corresponds to a completed milestone. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.2.0] - 2026-12-30

Milestone 1: data and contracts.

### Added

- Dataset download with resume, checksum and column checks.
- Profile of the full dataset, with checks for the assumptions the pipeline
  relies on.
- JSON schemas for impression, click and conversion events.
- Shared definitions and semantics for 20 user and campaign features.
- Event timeline that places every event at the time it happened, with an
  option to sample a percentage of users.

### Changed

- Conversions are identified by `conversion_id` and user together, because
  `conversion_id` alone is not unique.
- `time_since_last_click` and `cpo` are excluded from impression events.

## [0.1.0] - 2026-12-30

Milestone 0: foundation.

### Added

- Requirements, target architecture and the first design decisions.
- Python tooling, a preflight check and continuous integration.
- Local Kafka and Redis services with a persistence smoke test.

[0.2.0]: https://github.com/pharwadekar/adstream/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/pharwadekar/adstream/releases/tag/v0.1.0
