# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Tests (platform phase-180)

- The `natsconn` and `streams` tests also run on nats-server 2.14.11, from `natsserver.mod`. `go.mod` is unchanged, so nothing that imports this module needs a newer Go.

## [0.11.0] - 2026-12-23

### Added (market-data phase-42a)

- `streams`: `EDGAR` (statement values from SEC filings, a work queue read by `market-store-edgar`) and `EDGAR_LIVE` (the values of filings accepted now, for any number of consumers; the oldest go after 7 days or past 128 MiB, and the database has them all), with their subjects.

## [0.10.0] - 2026-12-22

### Added (data-boundaries phase-3a)

- `natsconn.Connect` sends a login when `NATS_CREDENTIALS_DIR` names a directory with the files `username` and `password` (a mounted Secret).
  Set but empty, missing or unreadable is an error at start, and so is a login or reply prefix given by the URL or an option as well.
  Unset, it connects without a login as before and logs one warning.
- The files are read again at each reconnect, so a new password needs no restart.
  Files that can no longer be read, or that name another user, are logged and the last login read is sent.
- With a login from the directory, replies arrive under `_INBOX_<username>` in place of `_INBOX`.
- The `natsconn_login` gauge: 1 if the named connection sends a login, 0 if not.

### Changed (data-boundaries phase-3a)

- A connection keeps trying after the server refuses it; nats.go closed it after the same refusal twice.
  A refusal of the first connect is logged once.
- The log line for a connection that is not up at start reads `nats not connected yet, retrying in the background`.
- Tests run against nats-server 2.12.15, the version the cluster runs, and hold the login behaviour it is relied on for.

## [0.9.0] - 2026-12-18

### Added (platform phase-102e)

- `bao.Client.ReadSecretContext(ctx, path)` and `WriteSecretContext(ctx, path, data)`: every request they make, the re-login and retry after a 403 included, ends when `ctx` does, with an error that wraps `ctx`'s.
  Waiting for another caller's re-login ends then too.
  A write cut short may still have been stored.
  `ReadSecret` and `WriteSecret` are these with `context.Background()`, and behave as before.
- `bao.NewContext(ctx, cfg)`: `New` with the initial Kubernetes login ending when `ctx` does.

Known limits of the context forms, none reached by a service's configuration on this date:

- The service-account token file, TLS certificate files named by `BAO_` or `VAULT_` variables, and the library's SRV lookup (`BAO_SRV_LOOKUP`) are read without watching `ctx`.
- With `BAO_RATE_LIMIT` set, the library sends a request at once when the limiter's wait would outlast `ctx`.

## [0.8.0] - 2026-12-13

### Added (market-data phase-41b)

- `streams.EventsHistoryConfig(replicas)`: the `EVENTS_HISTORY` stream for history loads whose keys no live source writes (go-event-feed's `filings-history`, source `sec_history`): subjects `events_history.>`, work-queue retention, 128 MiB, discard new, duplicates window 2 minutes, as `FINRA` and `LISTINGS`.
- `streams.EventsHistory`, `EventsHistoryAll`, `SubjectEventsHistory`, `EventsHistorySubject(source, eventType)` (`events_history.<source>.<event_type>`) and `EventsHistoryConsumer` (`market-store-events-history`, go-market-store's batched durable).

### Fixed (platform phase-115a)

- A 403 whose body breaks off (a cut connection) is still treated as a 403: with Kubernetes auth the client logs in again and retries once.
  It returned the read error and kept the expired token.

### Changed (platform phase-115a)

- `bao` refuses an OpenBao response body over 8 MiB: reading past the limit fails with `bao: response body is over the 8388608 byte limit (HTTP status <n>)`.
  It applies to every response `bao` reads (secret reads and writes, logins, error responses); before, a body was read whole, whatever its size.
  A refused write response reports an error although the server may have stored the write.
  A 403 over the limit is still treated as a 403: with Kubernetes auth the client logs in again and retries once.

### Tests (platform phase-115a)

- `natsconn`: the first open of a consumer neither pauses nor counts as a recovery, and a recovery does both.
- `natsconn`: a message that is retried is handled after messages published after it.
- The `bao` and span test helpers no longer read `BAO_`, `VAULT_` or `OTEL_` settings from the environment.

## [0.7.0] - 2026-12-12

### Added (market-data phase-32)

- `natsconn.Outcome`: what a handler decided for a message: `Written`, `Skipped(reason, err)`, `Retry(delay, err)` or `Terminated(reason, err)`.
  The zero `Outcome` is unset, never success: the message is retried after `DefaultRetryDelay` (5 s), logged at error level and counted as `unset`.
- `RunnerConfig.Process` and `RunnerConfig.ProcessBatch` return outcomes, and the runner settles each message from its outcome: Ack for written and skipped, `NakWithDelay` for retry, `TermWithReason` for terminated (the server stops redelivering, removes the message from a work-queue stream as an ack would, and publishes a `MSG_TERMINATED` advisory with the reason if it is a word of lower-case letters, digits and underscores up to 64 bytes, else `terminated`; the error, which can quote the message's data, stays in the handler's logs).
  A batch result shorter than the batch leaves the missing messages unset, and the handler gets a copy of the batch slice, so reordering it cannot pair an outcome with another message.
  `Process`, like batch mode, refuses a finite `Consumer.MaxDeliver`: a Retry promises the message comes again.
  New metrics: `natsconn_messages_settled_total{consumer,outcome}` and `natsconn_settle_errors_total{consumer}`.
- `natsconn.Sink[T]` (`NewSink(SinkConfig[T])`): a `ProcessBatch` for consumers that write a batch's items in one transaction.
  `Decode` appends a message's items to an empty slice of the sink's storage (capped at `MaxItemsPerMessage`, so it cannot reach other messages' items or grow past the bound), or defers the message to after the write (`Later`), or settles it at once (`Final`); a message given no decision, or items with `Later` or `Final`, is left unset and its items dropped.
  `Later` holds per batch: a retried item can come back after its `Later` message, so `apply` judges from what is stored.
  `Write` stores the items, all or none, must be idempotent per item, and must not keep them; it gets a shallow copy, so normalising the items' own fields cannot misdirect the halving after a refusal (the copy adds up to `MaxItems` items while a write runs), and what is reachable through an item is read-only.
  No `Decode` sees a slot an earlier decode wrote: unbounded, it appends into a fresh slice that the sink copies; bounded, the unused slots are cleared after each message.
  `Later` messages are applied independently of one another's outcomes.
  A write the database refuses for one message's data (`Permanent`) is halved down to that message, which `Refused` settles as terminated or skipped (any other outcome is taken as terminated; default `rejected`).
  A transient failure retries every message not yet written and every `Later` message, without applying any, and so does a message that `Decode` left to come again.
  Optional: `Order` (write order of the batch's item messages by their first item), or `MaxItems` and `MaxItemsPerMessage` (the decoded items held at once; a bigger message is terminated as `too_many_items`), not both; `OnRetry`, `RetryDelay`, `Timeout`.

### Deprecated (market-data phase-32)

- `RunnerConfig.Handler` and `RunnerConfig.BatchHandler`, in favour of `Process` and `ProcessBatch`: a handler that settles its own messages can leave one unsettled, and its outcomes are not counted.
  They keep working; they go once the remaining consumers have moved.

### Fixed (platform phase-114d)

- `telemetry.Transport(nil)` wraps a copy of `http.DefaultTransport` taken at its first call instead of the default itself: Go's settings and whatever the program set on the default before then (a proxy, a CA), plus a 3-minute `ResponseHeaderTimeout` (`telemetry.ResponseHeaderTimeout`).
  A client that sets no `Timeout` no longer waits for ever on a server that sends no headers, and the deadline does not reach other users of the default.
  Every caller found sets its own `Timeout` (the longest is 120 s), and for those the client's deadline still decides.
  This is the site the shared Semgrep rule `default-transport-or-client` reports, which `go-ci-reusable.yml` now runs.

## [0.6.0] - 2026-12-11

### Changed (market-data phase-23)

- `EventsMaxBytes` is 512 MiB, up from 128 MiB.
  At about 25 MB a day (measured 2026-12-11) the old cap held 5.3 of `EVENTS`' 7 days, and with discard-old a store outage longer than that lost events; 512 MiB holds about 20 days, so the 7-day `MaxAge` binds first.
  It takes effect when go-event-feed, the stream's only declarer, takes this release.
  go-event-feed's `internal/publisher/publisher_test.go` asserts the old 128 MiB and must change with the bump.
  Rollback: a go-event-feed built on an earlier go-platform re-declares `EVENTS` at 128 MiB on start, and with discard old NATS then evicts everything above 128 MiB at once, consumed or not; once this cap is live, roll go-event-feed back only to a build on this release or later.

### Removed (market-data phase-23)

- `SubjectPositions` (`market.positions`): nothing published or read it; the feed's positions are in `market.account`.
  Breaking for source that names it: go-schwab-feed v0.16.0 and earlier do not compile against this release; go-schwab-feed drops the constant in the same phase (v0.17.0).

## [0.5.0] - 2026-12-09

### Added (market-data phase-29)

- `natsconn.Run` has a batch mode: set `RunnerConfig.BatchHandler` instead of `Handler` and it receives up to `BatchSize` messages at a time (default 500), handed over when the batch is full or `BatchLinger` (default 100ms) after its first message.
  It is for a consumer whose cost is a round trip per message: one call can write a batch in one transaction and send its acks without waiting.
  The consume loop is unchanged, so every recovery behaviour of `Run` holds in batch mode; a batch is admitted under the same rule as a single message, and `Run` returns only after an admitted batch has finished.
  `Consumer.MaxAckPending` must be 0, -1 or at least `BatchSize`, and `PullMaxMessages` defaults to `BatchSize`.
  With more than one message unacked, a redelivered message can arrive after later ones: a handler that needs one message handled after another must not rely on delivery order.
- `natsconn.StartProcessBatch` starts one `process <destination>` span for a batch: a root span linked to each message's publisher trace, with `messaging.batch.message_count`.
- `streams` holds the FINRA and LISTINGS stream definitions (`FinraConfig`, `ListingsConfig`), their subjects and the names of go-market-store's durable consumers on them, moved unchanged from go-event-feed.

### Fixed (market-data phase-29)

- `natsconn.Run` reads the limits of the consumer as the server returns it on every open: a pull size left to its default is capped at the effective `MaxRequestBatch`, and a pull size or `PullExpiry` the caller set above the server's limit, or (in batch mode) an effective `MaxAckPending` below `BatchSize`, stops `Run` with a configuration error.
  Before, a server or account `max_request_batch` below 500 made the server refuse every pull, and nothing was consumed.
- The watcher stops `Run` with `ErrConnClosed` as soon as the connection is closed for good, rather than counting it as an outage until `MaxRecovery`.

### Changed (platform phase-108)

- `.github/workflows/ci.yml` is a short caller of `chalupa-infra/.github/workflows/go-ci-reusable.yml` instead of a copied file.
  CI now also runs `go test -race`, golangci-lint and the Conventional Commits PR-title check, and passes no secret to the shared workflow (the module has no private dependency).

## [0.4.1] - 2026-12-03

### Fixed
- `natsconn.Connect` logs only a server's scheme and host on connect and reconnect.
  Before, a token URL (`nats://token@host`) was logged in clear.
- `natsconn.Connect` no longer returns a URL parser's text, which quotes pieces of the URL, and it now rejects a server list that shows a credential split apart: an `@` left in a path, query or fragment (an unencoded `/`, `?` or `#`; a websocket URL with its userinfo in place is exempt), or a comma that cut a password or token in two.
- `telemetry.NewServer` gives a client 5 seconds to send a request's headers.
- `bao.New` accepts a `unix://` address again, for reads, writes and Kubernetes login.

## [0.4.0] - 2026-12-03

### Changed
- The repository is renamed from `go-telemetry` to `go-platform`, and the module path is now `github.com/Chalupa-Tech/go-platform`.
  Tags up to v0.3.0 keep the old path; an importer switches path when it moves to v0.4.0.
- The `telemetry` package moves from the module root to `github.com/Chalupa-Tech/go-platform/telemetry`, beside the new packages.
  Its API is unchanged apart from the addition below: an importer changes the import path and nothing else.
- Requires nats.go v1.53.0, whose message iterators remove their connection-status listeners when stopped (v1.49.0 kept one per iterator); services on v1.42 or v1.49 move up when they import this version.
  v1.53.0 is the newest release that builds with Go 1.25.
- Importers' module graphs now include the NATS client, the NATS server (a test dependency of `natsconn`) and the OpenBao API client, whichever packages they import.
  A binary links only the packages it imports.

### Added
- `telemetry.Init` takes options; `WithLogLevel` sets the global logger's level (a `*slog.LevelVar` can change it at run time).
  The three-argument call is unchanged.
- `natsconn.Connect`: a NATS connection that reconnects forever every 2s, retries a failed first connect in the background, logs each disconnect, reconnect, close and async error once, and keeps `natsconn_connected` and `natsconn_disconnects_total` current.
  `Conn.Connected()` suits a readiness check.
- `natsconn.Run`: a durable pull-consumer loop that classes each iterator error (timeout, transient, terminal, closed), backs off with a cap and jitter after every error, recreates a deleted or lost consumer, returns `ErrConnClosed` on a closed connection and `ErrRecoveryTimeout` after `MaxRecovery` (default 2 minutes) of failure.
  Counted in `natsconn_consume_errors_total{class}` and `natsconn_consumer_recreations_total`.
- `natsconn` trace helpers: `HeaderCarrier`, `Inject`, `Extract`, `StartPublish` and `StartProcess`, which carry W3C trace context on NATS message headers.
  `Run` starts a process span per message that continues the publisher's trace.
- `bao`: the OpenBao client from go-schwab-auth (`New`, `ReadSecret`, `WriteSecret`, re-login and one retry on 403), with its tests.
  `ReadCredentials` and `WriteTokenMetadata` stay in go-schwab-auth.
- `streams`: names, subjects, subject builders and one `StreamConfig` function per stream (`TokensConfig`, `MarketConfig`, `EventsConfig`), copied from the services without changing a field.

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
