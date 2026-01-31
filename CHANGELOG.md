# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.2] - 2026-01-30

### Fixed
- Fixed context propagation in telemetry.go.

### Fixed

- Downgraded Go version requirement to `1.23` to align with fleet standards and fix `go mod tidy` issues.

## [0.1.0] - 2026-01-20

### Added

- Initial release of `go-telemetry` library.
- OTLP gRPC exporter support.
- JSON structured logging via `slog`.
