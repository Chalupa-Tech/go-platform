# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-04-04

### Added
- `Server` type for standard instrumented admin HTTP surface (`/healthz`, `/readyz`, `/metrics`)
- `WithReadyCheck` and `WithHandler` functional options for Server customization

### Fixed
- CI workflow updated to Go 1.25 to match go.mod requirement

## [0.2.0] - 2026-03-25

### Added
- Trace-aware slog handler: automatically injects `trace_id` and `span_id` into log records when a span is active in context
- `Middleware(next http.Handler) http.Handler` — HTTP server middleware using `otelhttp` for automatic server spans
- `Transport(base http.RoundTripper) http.RoundTripper` — HTTP client transport wrapper for automatic client spans

### Changed
- Upgraded OpenTelemetry dependencies to v1.42.0
- Upgraded Go minimum version to 1.25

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
