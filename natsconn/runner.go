package natsconn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
)

// ErrorClass is how the runner treats an error from the message iterator.
type ErrorClass string

const (
	// ClassTimeout is a wait that ended with nothing to deliver.
	ClassTimeout ErrorClass = "timeout"
	// ClassTransient is any other error the iterator may get past on its own.
	ClassTransient ErrorClass = "transient"
	// ClassTerminal means the iterator or its consumer is gone: the runner
	// recreates the consumer and opens a new iterator.
	ClassTerminal ErrorClass = "terminal"
	// ClassClosed means the NATS connection is closed for good: nothing can
	// recover, and Run returns ErrConnClosed.
	ClassClosed ErrorClass = "closed"
)

var allClasses = []ErrorClass{ClassTimeout, ClassTransient, ClassTerminal, ClassClosed}

var (
	// ErrConnClosed is returned by Run when the NATS connection is closed.
	ErrConnClosed = errors.New("natsconn: connection closed")
	// ErrRecoveryTimeout is returned by Run when it has failed to consume for
	// longer than RunnerConfig.MaxRecovery.
	ErrRecoveryTimeout = errors.New("natsconn: consume did not recover in time")

	// errDisconnected is the failure recorded for an outage, during which
	// the iterator itself reports nothing.
	errDisconnected = errors.New("natsconn: disconnected from NATS")
)

// Defaults for RunnerConfig fields left zero.
const (
	DefaultMaxRecovery    = 2 * time.Minute
	DefaultBackoffInitial = 250 * time.Millisecond
	DefaultBackoffMax     = 10 * time.Second
	DefaultPullExpiry     = 30 * time.Second
	DefaultPullHeartbeat  = 5 * time.Second
	DefaultBatchSize      = 500
	DefaultBatchLinger    = 100 * time.Millisecond
)

// RunnerConfig configures Run.
type RunnerConfig struct {
	// Stream is the stream the consumer reads. Required.
	Stream string
	// Consumer is the durable consumer's configuration. Durable (or Name) is
	// required, and AckPolicy must be AckExplicitPolicy (the zero value).
	// Run applies it with CreateOrUpdateConsumer at start and again whenever
	// the consumer is lost. A consumer recreated after it was deleted has no
	// position: it starts where DeliverPolicy says, as it would on a process
	// restart, so on a limits-retention stream the default DeliverAll replays
	// the retained history. Choose DeliverPolicy, or make the handler
	// idempotent, with that in mind. A message buffered in the client when Run
	// stops has been counted as delivered by the server: with a finite
	// MaxDeliver, one on its last attempt is not redelivered.
	Consumer jetstream.ConsumerConfig
	// Process handles one message and returns its Outcome, from which the
	// runner acks, naks or terms it (see Outcome); the handler does not
	// settle the message itself. ctx carries the publisher's trace context
	// and the runner's process span. Exactly one of Process, ProcessBatch,
	// Handler and BatchHandler is set.
	Process func(ctx context.Context, msg jetstream.Msg) Outcome
	// ProcessBatch, set instead of Process, handles a batch as BatchHandler
	// does (everything said there about batches holds) and returns one
	// Outcome per message, by index; the runner settles each. A message
	// with no outcome (a shorter result, or the zero Outcome) is retried
	// after DefaultRetryDelay and counted as unset. Sink builds one.
	ProcessBatch func(ctx context.Context, msgs []jetstream.Msg) []Outcome

	// Handler processes one message and acks, naks or terms it itself.
	//
	// Deprecated: use Process, so the runner settles and counts each
	// message and a handler cannot leave one unsettled.
	Handler func(ctx context.Context, msg jetstream.Msg)

	// BatchHandler, set instead of Handler, receives up to BatchSize
	// messages at a time, in the order they were delivered, and acks, naks
	// or terms each of them. ctx carries the runner's process span for the
	// batch, linked to each message's publisher trace.
	//
	// Use it when each message costs a round trip to a database: one call
	// can write a batch in one transaction, and its acks are sent without
	// waiting. With more than one message unacked, delivery order is not
	// handling order across failures: a redelivered message can arrive
	// after later ones, and two processes on one durable each get part of
	// the stream. A handler that needs one message handled after others
	// must not rely on delivery order. A batch holds one delivery per
	// stream sequence, but a message can come again in a later batch
	// (at-least-once), so the handler must be idempotent.
	//
	// Deprecated: use ProcessBatch, so the runner settles and counts each
	// message and a handler cannot leave one unsettled.
	BatchHandler func(ctx context.Context, msgs []jetstream.Msg)
	// BatchSize is the most messages in one batch. Default 500.
	// Consumer.MaxAckPending must be 0 (the server's default), -1, or at
	// least BatchSize: the server delivers no more unacked messages than
	// that, so a smaller value would never fill a batch.
	BatchSize int
	// BatchLinger is how long a batch waits for more messages after its
	// first one arrives before it is handed over. Default 100ms.
	BatchLinger time.Duration

	// Destination names the process span ("process <Destination>").
	// Default: Stream. Keep it low-cardinality: not a per-symbol subject.
	Destination string
	// Logger defaults to slog.Default().
	Logger *slog.Logger

	// MaxRecovery is how long Run keeps failing before it returns
	// ErrRecoveryTimeout so the process can exit. Default 2 minutes.
	MaxRecovery time.Duration
	// BackoffInitial and BackoffMax bound the pause after each error; the
	// pause doubles up to BackoffMax, with jitter. Defaults 250ms and 10s.
	BackoffInitial time.Duration
	BackoffMax     time.Duration

	// PullMaxMessages is the number of messages buffered in the client.
	// Zero keeps the nats.go default, or BatchSize in batch mode.
	PullMaxMessages int
	// PullExpiry and PullHeartbeat set the pull request's lifetime and idle
	// heartbeat. Two missed heartbeats end the iterator with ErrNoHeartbeat,
	// which is how a consumer that vanished without notice is noticed.
	// Defaults 30s and 5s; the heartbeat must be within 500ms-30s and at
	// most half the expiry.
	PullExpiry    time.Duration
	PullHeartbeat time.Duration

	// pullDerived: PullMaxMessages was set from BatchSize, not by the caller.
	pullDerived bool

	// Test hooks.
	onError    func(ErrorClass, error)
	onRecreate func()
	onHealthy  func()
}

// batched reports whether the runner hands over batches.
func (c *RunnerConfig) batched() bool { return c.BatchHandler != nil || c.ProcessBatch != nil }

func (c *RunnerConfig) name() string {
	if c.Consumer.Durable != "" {
		return c.Consumer.Durable
	}
	return c.Consumer.Name
}

func (c *RunnerConfig) applyBatchDefaults() error {
	if c.BatchSize < 0 || c.BatchLinger < 0 {
		return fmt.Errorf("natsconn: BatchSize %d and BatchLinger %s must not be negative", c.BatchSize, c.BatchLinger)
	}
	if c.BatchSize == 0 {
		c.BatchSize = DefaultBatchSize
	}
	if c.BatchLinger == 0 {
		c.BatchLinger = DefaultBatchLinger
	}
	if c.Consumer.MaxDeliver > 0 {
		// A message waiting in a batch spends its ack wait, so it can be
		// delivered again before its handler runs: a finite budget could run
		// out before the message is ever handled.
		return fmt.Errorf("natsconn: Consumer.MaxDeliver %d: batch mode needs unlimited deliveries", c.Consumer.MaxDeliver)
	}
	if c.PullMaxMessages <= 0 {
		c.PullMaxMessages = c.BatchSize
		c.pullDerived = true
	}
	return nil
}

func (c *RunnerConfig) applyDefaults() error {
	if c.Stream == "" {
		return errors.New("natsconn: RunnerConfig.Stream is required")
	}
	if c.name() == "" {
		return errors.New("natsconn: RunnerConfig.Consumer needs Durable or Name")
	}
	set := 0
	for _, isSet := range []bool{c.Process != nil, c.ProcessBatch != nil, c.Handler != nil, c.BatchHandler != nil} {
		if isSet {
			set++
		}
	}
	if set != 1 {
		return errors.New("natsconn: RunnerConfig needs exactly one of Process, ProcessBatch, Handler and BatchHandler")
	}
	if c.batched() {
		if err := c.applyBatchDefaults(); err != nil {
			return err
		}
	}
	if c.Process != nil && c.Consumer.MaxDeliver > 0 {
		// A Retry outcome promises the message comes again; a finite budget
		// would drop it once spent. Terminated is how a message stops.
		return fmt.Errorf("natsconn: Consumer.MaxDeliver %d: Process needs unlimited deliveries", c.Consumer.MaxDeliver)
	}
	if c.Consumer.AckPolicy != jetstream.AckExplicitPolicy {
		// A message buffered in the client when Run stops is left unacked so
		// the server redelivers it; without explicit acks it would be lost.
		return errors.New("natsconn: RunnerConfig.Consumer must use AckExplicitPolicy")
	}
	if c.Destination == "" {
		c.Destination = c.Stream
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.MaxRecovery <= 0 {
		c.MaxRecovery = DefaultMaxRecovery
	}
	if c.BackoffInitial <= 0 {
		c.BackoffInitial = DefaultBackoffInitial
	}
	if c.BackoffMax <= 0 {
		c.BackoffMax = DefaultBackoffMax
	}
	if c.BackoffMax < c.BackoffInitial {
		return fmt.Errorf("natsconn: BackoffMax %s is below BackoffInitial %s", c.BackoffMax, c.BackoffInitial)
	}
	if c.PullExpiry <= 0 {
		c.PullExpiry = DefaultPullExpiry
	}
	if c.PullHeartbeat <= 0 {
		c.PullHeartbeat = DefaultPullHeartbeat
	}
	if c.PullHeartbeat < 500*time.Millisecond || c.PullHeartbeat > 30*time.Second {
		// nats.go refuses an idle heartbeat outside this range.
		return fmt.Errorf("natsconn: PullHeartbeat %s must be within 500ms-30s", c.PullHeartbeat)
	}
	// The caller's own consumer limits, by the rule tryOpen applies to the
	// limits the server returns on every open.
	batchSize := 0
	if c.batched() {
		batchSize = c.BatchSize
	}
	pull, err := pullSize(c.PullMaxMessages, c.pullDerived, c.PullExpiry, batchSize, &jetstream.ConsumerInfo{Config: c.Consumer})
	if err != nil {
		return fmt.Errorf("natsconn: %w", err)
	}
	if c.PullMaxMessages > 0 {
		c.PullMaxMessages = pull
	}
	if c.PullHeartbeat*2 > c.PullExpiry {
		return fmt.Errorf("natsconn: PullHeartbeat %s must be under half of PullExpiry %s", c.PullHeartbeat, c.PullExpiry)
	}
	return nil
}

// Run consumes from a durable pull consumer until ctx is cancelled (it then
// returns nil) or it cannot go on (it returns an error and the caller should
// exit so the process restarts).
//
// It reads with a Messages() iterator and handles every error itself:
//   - every error is classed (see ErrorClass) and counted in
//     natsconn_consume_errors_total, and every error is followed by a pause
//     that doubles up to BackoffMax, with jitter, so it never spins;
//   - a terminal error (iterator closed, consumer deleted or not found, missed
//     heartbeats) stops the iterator, reapplies the consumer configuration with
//     CreateOrUpdateConsumer and opens a new iterator, counted in
//     natsconn_consumer_recreations_total;
//   - a closed connection returns ErrConnClosed at once;
//   - while the connection is down the iterator blocks quietly and resumes on
//     its own after the reconnect, so a watcher checks the connection on a
//     short tick instead: each outage it sees (down now, or a reconnect since
//     the last tick) is counted once as a transient failure;
//   - failing for longer than MaxRecovery returns ErrRecoveryTimeout, enforced
//     by the watcher during waits, pauses and consumer recreation too.
//     A verdict still pending at the deadline (a live iterator that has not yet
//     waited a whole quiet interval) is awaited for at most one more interval.
//     Failing ends with a delivered message, or with an interval of
//     max(PullExpiry, 4*PullHeartbeat) in which a live iterator waited in
//     Next, connected throughout, with no error, reconnect or recreation (an
//     idle but healthy pull: a dead pull reports missed heartbeats within
//     that interval). Recreating the consumer, or time spent backing off,
//     does not end it.
//
// One Next call is in flight at a time and is never interrupted except at
// shutdown: the iterator's reconnect handling is per call in nats.go, and
// splitting a disconnect and its reconnect across calls leaves it stalled.
//
// The handler runs with ctx, not with the runner's give-up signal, so a
// message being handled when Run gives up is finished first. No handler
// starts once ctx ends or Run gives up; a message taken at that moment is left
// unacked and redelivered.
//
// A failure is logged when it starts, when its class changes, and when
// consumption recovers; not once per attempt.
//
// In batch mode (ProcessBatch or BatchHandler) the loop above is unchanged:
// it hands each message to a batcher instead of a handler, and the batcher
// hands a batch over when it holds BatchSize messages or BatchLinger after
// its first message. A batch is admitted under the same rule as a single
// message: none starts once ctx ends or Run gives up, its messages are then
// left unacked for redelivery, and Run returns only after an admitted batch
// has finished.
func Run(ctx context.Context, js jetstream.JetStream, cfg RunnerConfig) error {
	if err := cfg.applyDefaults(); err != nil {
		return err
	}
	if js == nil {
		return errors.New("natsconn: Run needs a JetStream context")
	}
	r := &runner{
		cfg:     cfg,
		batched: cfg.batched(),
		js:      js,
		log:     cfg.Logger.With("stream", cfg.Stream, "consumer", cfg.name()),
		metrics: runnerMetricsFor(cfg.name()),
		backoff: newBackoff(cfg.BackoffInitial, cfg.BackoffMax),
		// An interval this long, connected throughout with no error, shows
		// the pull is healthy: it is longer than the two missed heartbeats
		// that end a dead iterator.
		quietFor: max(cfg.PullExpiry, 4*cfg.PullHeartbeat),
		tick:     min(max(cfg.MaxRecovery/10, 50*time.Millisecond), time.Second),
	}
	if cfg.Process != nil || cfg.ProcessBatch != nil {
		r.settler = newSettler(cfg.name(), r.log)
	}
	return r.run(ctx)
}

type runner struct {
	cfg      RunnerConfig
	js       jetstream.JetStream
	log      *slog.Logger
	metrics  runnerMetrics
	settler  *settler // nil unless Process or ProcessBatch is set
	quietFor time.Duration
	tick     time.Duration
	batched  bool
	// parent is the caller's context; halt ends the derived one. Every fatal
	// decision calls halt under mu, so admitLocked sees it at once.
	parent context.Context
	halt   context.CancelCauseFunc

	// mu guards the failure state, shared by the consume loop and the watcher.
	mu           sync.Mutex
	backoff      *backoff
	failingSince time.Time  // zero while healthy
	lastClass    ErrorClass // class last logged in this failure
	failures     int        // errors in this failure
	quietSince   time.Time  // last error, reconnect or recreation
	waitingSince time.Time  // since a live iterator has been read without error; zero otherwise
	inOutage     bool       // the watcher has counted the current outage
}

func (r *runner) run(parent context.Context) error {
	ctx, giveUp := context.WithCancelCause(parent)
	r.parent, r.halt = parent, giveUp
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.watch(ctx, giveUp)
	}()

	var batches chan jetstream.Msg
	if r.batched {
		batches = make(chan jetstream.Msg, r.cfg.BatchSize)
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.batch(ctx, parent, batches)
		}()
	}

	// stop gives up under the lock the batcher admits under, so no batch
	// starts once consume has returned, even before its iterator is stopped.
	stop := func() {
		r.mu.Lock()
		giveUp(nil)
		r.mu.Unlock()
	}
	err := r.consume(ctx, parent, batches, stop)
	giveUp(nil)
	wg.Wait()

	if parent.Err() != nil {
		r.log.Info("consume runner stopping", "reason", parent.Err())
		return nil
	}
	if err != nil {
		return err
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// consume reads until ctx ends (it returns nil) or a failure is fatal.
// Handlers get hctx, which ends only with the caller's context. In batch mode
// each message goes to batches instead of a handler. stop runs as consume
// returns, before its iterator is stopped.
func (r *runner) consume(ctx, hctx context.Context, batches chan<- jetstream.Msg, stop func()) error {
	defer stop()
	iter, err := r.open(ctx, false)
	if err != nil || iter == nil {
		return err
	}
	defer func() { iter.Stop() }()
	defer stop() // before the iterator is stopped
	r.log.Info("consume runner started")

	for {
		r.mu.Lock()
		r.waitingSince = time.Now()
		r.mu.Unlock()

		msg, err := iter.Next(jetstream.NextContext(ctx))
		sctx, span := hctx, trace.SpanFromContext(context.Background())
		if err == nil && !r.batched { // span first, so nothing runs between admission and the handler
			sctx, span = StartProcess(hctx, r.cfg.Destination, msg.Headers())
		}

		// Decide under the lock the watcher gives up under: either the
		// give-up came first and no handler starts (a message taken at that
		// moment is left unacked, for redelivery), or the handler is
		// admitted and runs to the end with the caller's context.
		r.mu.Lock()
		r.waitingSince = time.Time{}
		if !r.admitLocked(ctx) {
			r.mu.Unlock()
			return nil
		}
		if err == nil {
			// A message buffered before an outage proves nothing about the
			// connection: only a delivery while it is up ends a failure.
			if !r.inOutage && r.js.Conn().IsConnected() {
				r.healthyLocked()
			}
			r.mu.Unlock()
			if r.batched {
				select {
				case batches <- msg:
				case <-ctx.Done():
					return nil
				}
				continue
			}
			r.handle(sctx, span, msg)
			continue
		}
		r.mu.Unlock()

		class := classify(err)
		if fatal := r.fail(class, err); fatal != nil {
			return fatal
		}
		if class == ClassTerminal {
			iter.Stop()
			next, err := r.open(ctx, true)
			if err != nil || next == nil {
				return err
			}
			iter = next
			continue
		}
		if !sleep(ctx, r.nextBackoff()) {
			return nil
		}
	}
}

// watch counts outages the iterator does not report, enforces MaxRecovery
// while the consume loop is blocked, and ends a failure after a quiet,
// connected interval.
func (r *runner) watch(ctx context.Context, giveUp context.CancelCauseFunc) {
	nc := r.js.Conn()
	seen := nc.Stats().Reconnects
	t := time.NewTicker(r.tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		reconnects := nc.Stats().Reconnects
		connected := nc.IsConnected()
		now := time.Now()

		r.mu.Lock()
		var fatal error
		switch {
		case nc.IsClosed():
			// Closed for good. The consume loop would see this in Next, but it
			// may be blocked handing a message to a busy batch: decide here, so
			// no further batch is admitted on a connection that cannot ack.
			fatal = r.failLocked(ClassClosed, nats.ErrConnectionClosed, now)
		case !connected:
			r.quietSince = now
			if !r.inOutage {
				r.inOutage = true
				fatal = r.failLocked(ClassTransient, errDisconnected, now)
			}
		case reconnects != seen:
			// Back up, but it went down since the last tick: count the outage
			// if this is the first sight of it.
			r.quietSince = now
			if !r.inOutage {
				fatal = r.failLocked(ClassTransient, errDisconnected, now)
			}
			r.inOutage = false
		default:
			r.inOutage = false
		}
		seen = reconnects

		if fatal == nil && !r.failingSince.IsZero() {
			// A live iterator is one waiting in Next on a connection that is
			// up. Once it has waited a whole quiet interval with nothing going
			// wrong, the pull is healthy. A verdict that is still pending at
			// the deadline is awaited, for at most one more quiet interval.
			since := r.waitingSince
			if r.quietSince.After(since) {
				since = r.quietSince
			}
			live := connected && !r.waitingSince.IsZero()
			failing := now.Sub(r.failingSince)
			switch {
			case live && now.Sub(since) >= r.quietFor:
				r.healthyLocked()
			case failing <= r.cfg.MaxRecovery:
			case live && failing <= r.cfg.MaxRecovery+r.quietFor:
			default:
				fatal = r.giveUpLocked(r.lastClass, errDisconnectedOrStalled(connected), failing)
			}
		}
		if fatal != nil {
			// Under the lock, so the consume loop either sees the give-up
			// before admitting a handler or has admitted it already.
			giveUp(fatal)
			r.mu.Unlock()
			return
		}
		r.mu.Unlock()
	}
}

func errDisconnectedOrStalled(connected bool) error {
	if connected {
		return errors.New("natsconn: no delivery or healthy interval since the failure began")
	}
	return errDisconnected
}

// open applies the consumer configuration and opens an iterator, retrying
// with backoff. recreate marks a recovery from a terminal error: it pauses
// first and is counted. It returns a nil iterator and nil error when ctx ends.
func (r *runner) open(ctx context.Context, recreate bool) (jetstream.MessagesContext, error) {
	for attempt := 0; ; attempt++ {
		if recreate || attempt > 0 {
			if !sleep(ctx, r.nextBackoff()) {
				return nil, nil
			}
		}
		iter, err := r.tryOpen(ctx)
		if err == nil {
			r.mu.Lock()
			r.quietSince = time.Now()
			r.mu.Unlock()
			if recreate {
				r.metrics.recreation.Inc()
				if r.cfg.onRecreate != nil {
					r.cfg.onRecreate()
				}
				r.log.Info("consumer recreated")
			}
			return iter, nil
		}
		if ctx.Err() != nil {
			return nil, nil
		}
		if errors.Is(err, jetstream.ErrInvalidOption) {
			// A configuration error: retrying cannot fix it.
			r.mu.Lock()
			r.halt(err)
			r.mu.Unlock()
			return nil, err
		}
		if fatal := r.fail(classify(err), err); fatal != nil {
			return nil, fatal
		}
	}
}

func (r *runner) tryOpen(ctx context.Context) (jetstream.MessagesContext, error) {
	cons, err := r.js.CreateOrUpdateConsumer(ctx, r.cfg.Stream, r.cfg.Consumer)
	if err != nil {
		return nil, fmt.Errorf("creating consumer: %w", err)
	}
	opts := []jetstream.PullMessagesOpt{
		jetstream.PullExpiry(r.cfg.PullExpiry),
		jetstream.PullHeartbeat(r.cfg.PullHeartbeat),
		jetstream.WithMessagesErrOnMissingHeartbeat(true),
	}
	batchSize := 0
	if r.batched {
		batchSize = r.cfg.BatchSize
	}
	pull, err := pullSize(r.cfg.PullMaxMessages, r.cfg.pullDerived, r.cfg.PullExpiry, batchSize, cons.CachedInfo())
	if err != nil {
		return nil, err
	}
	opts = append(opts, jetstream.PullMaxMessages(pull))
	iter, err := cons.Messages(opts...)
	if err != nil {
		return nil, fmt.Errorf("opening message iterator: %w", err)
	}
	return iter, nil
}

// pullSize checks every limit of a consumer as the server holds it (the
// server may fill them in from its own limits) against what the runner will
// ask of it, and returns the pull size: requested (0 or less for nats.go's
// default), capped at the effective MaxRequestBatch. A size the caller chose
// above that limit, or an expiry above MaxRequestExpires, is a configuration
// error, since the server refuses every such pull; so is an effective
// MaxAckPending below batchSize (0 outside batch mode), which no batch could fill.
func pullSize(requested int, derived bool, expiry time.Duration, batchSize int, info *jetstream.ConsumerInfo) (int, error) {
	pull := requested
	if pull <= 0 {
		pull, derived = jetstream.DefaultMaxMessages, true
	}
	if info == nil {
		return pull, nil
	}
	if m := info.Config.MaxAckPending; batchSize > 0 && m > 0 && m < batchSize {
		return 0, fmt.Errorf("%w: the consumer's MaxAckPending %d is below BatchSize %d, so a batch could never fill", jetstream.ErrInvalidOption, m, batchSize)
	}
	if m := info.Config.MaxRequestExpires; m > 0 && expiry > m {
		return 0, fmt.Errorf("%w: PullExpiry %s is above the consumer's MaxRequestExpires %s", jetstream.ErrInvalidOption, expiry, m)
	}
	if m := info.Config.MaxRequestBatch; m > 0 && pull > m {
		if !derived {
			return 0, fmt.Errorf("%w: PullMaxMessages %d is above the consumer's MaxRequestBatch %d", jetstream.ErrInvalidOption, pull, m)
		}
		pull = m
	}
	return pull, nil
}

func (r *runner) nextBackoff() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.backoff.next()
}

// fail records one error and returns a non-nil error when Run must return.
func (r *runner) fail(class ErrorClass, err error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.quietSince = now
	r.waitingSince = time.Time{}
	return r.failLocked(class, err, now)
}

func (r *runner) failLocked(class ErrorClass, err error, now time.Time) error {
	r.metrics.errors[class].Inc()
	if r.cfg.onError != nil {
		r.cfg.onError(class, err)
	}
	if r.failingSince.IsZero() {
		r.failingSince = now
	}
	r.failures++

	if class == ClassClosed {
		r.log.Error("consume stopped: connection closed", "error", err)
		fatal := fmt.Errorf("%w: %w", ErrConnClosed, err)
		r.halt(fatal)
		return fatal
	}
	if failing := now.Sub(r.failingSince); failing > r.cfg.MaxRecovery {
		return r.giveUpLocked(class, err, failing)
	}
	if r.failures == 1 || class != r.lastClass {
		r.log.Warn("consume failing, retrying", "error", err, "class", class)
		r.lastClass = class
	}
	return nil
}

func (r *runner) giveUpLocked(class ErrorClass, err error, failing time.Duration) error {
	r.log.Error("consume did not recover", "error", err, "class", class,
		"failing_for", failing.Round(time.Millisecond), "errors", r.failures)
	fatal := fmt.Errorf("%w after %s: %w", ErrRecoveryTimeout, failing.Round(time.Millisecond), err)
	r.halt(fatal)
	return fatal
}

func (r *runner) healthyLocked() {
	if r.failingSince.IsZero() {
		return
	}
	if r.cfg.onHealthy != nil {
		r.cfg.onHealthy()
	}
	r.log.Info("consume recovered",
		"failing_for", time.Since(r.failingSince).Round(time.Millisecond), "errors", r.failures)
	r.failingSince = time.Time{}
	r.lastClass = ""
	r.failures = 0
	r.backoff.reset()
}

func (r *runner) handle(ctx context.Context, span trace.Span, msg jetstream.Msg) {
	defer span.End()
	if r.cfg.Process != nil {
		r.settler.settle(msg, r.cfg.Process(ctx, msg))
		return
	}
	r.cfg.Handler(ctx, msg)
}

// batch collects messages from in and hands each batch to the batch handler
// with hctx, until ctx ends. Messages not yet handed over are left unacked.
func (r *runner) batch(ctx, hctx context.Context, in <-chan jetstream.Msg) {
	for {
		var msgs []jetstream.Msg
		select {
		case <-ctx.Done():
			return
		case m := <-in:
			msgs = append(msgs, m)
		}
		linger := time.NewTimer(r.cfg.BatchLinger)
	fill:
		for len(msgs) < r.cfg.BatchSize {
			select {
			case m := <-in:
				msgs = append(msgs, m)
			case <-linger.C:
				break fill
			case <-ctx.Done():
				linger.Stop()
				return
			}
		}
		linger.Stop()
		msgs = latestDeliveries(msgs)

		// Span first, so nothing runs between admission and the handler. The
		// batch is admitted under the lock the watcher and stop give up
		// under, as a single message is in consume.
		sctx, span := StartProcessBatch(hctx, r.cfg.Destination, msgs)
		r.mu.Lock()
		admitted := r.admitLocked(ctx)
		r.mu.Unlock()
		if !admitted {
			return
		}
		r.handleBatch(sctx, span, msgs)
	}
}

// admitLocked reports whether a handler or batch may start: neither the
// caller's context nor the runner's has ended, and the connection is not
// closed for good. Called with mu held, the lock
// every fatal decision halts the runner under.
func (r *runner) admitLocked(ctx context.Context) bool {
	if ctx.Err() != nil || r.parent.Err() != nil {
		return false
	}
	if r.js.Conn().IsClosed() {
		// Closed for good since the watcher last looked: nothing admitted now
		// could ack. failLocked halts the runner with ErrConnClosed.
		_ = r.failLocked(ClassClosed, nats.ErrConnectionClosed, time.Now())
		return false
	}
	return true
}

func (r *runner) handleBatch(ctx context.Context, span trace.Span, msgs []jetstream.Msg) {
	defer span.End()
	if r.cfg.ProcessBatch != nil {
		// The handler gets a copy, so nothing it does to the slice can pair
		// an outcome with another message.
		r.settler.settleBatch(msgs, r.cfg.ProcessBatch(ctx, slices.Clone(msgs)))
		return
	}
	r.cfg.BatchHandler(ctx, msgs)
}

// latestDeliveries keeps one delivery per stream sequence: a message whose
// ack wait ran out while it waited in a batch is delivered again, and both
// copies can reach the same batch. The newest delivery takes the place of
// the first, so order is kept and an ack answers the current delivery. A
// message whose metadata cannot be read is kept as it is.
func latestDeliveries(msgs []jetstream.Msg) []jetstream.Msg {
	at := make(map[uint64]int, len(msgs))
	out := msgs[:0]
	for _, m := range msgs {
		md, err := m.Metadata()
		if err != nil {
			out = append(out, m)
			continue
		}
		if i, ok := at[md.Sequence.Stream]; ok {
			out[i] = m
			continue
		}
		at[md.Sequence.Stream] = len(out)
		out = append(out, m)
	}
	return out
}

// classify sorts an iterator or consumer error into an ErrorClass.
func classify(err error) ErrorClass {
	switch {
	case errors.Is(err, jetstream.ErrConnectionClosed), errors.Is(err, nats.ErrConnectionClosed):
		return ClassClosed
	case errors.Is(err, nats.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		return ClassTimeout
	case errors.Is(err, jetstream.ErrMsgIteratorClosed),
		errors.Is(err, jetstream.ErrConsumerDeleted),
		errors.Is(err, jetstream.ErrConsumerNotFound),
		errors.Is(err, jetstream.ErrNoHeartbeat),
		errors.Is(err, jetstream.ErrBadRequest):
		return ClassTerminal
	default:
		return ClassTransient
	}
}

// backoff doubles from initial to max; each pause is drawn from the upper
// half of the current step, so retries spread out but never drop to zero.
type backoff struct {
	initial, max, cur time.Duration
}

func newBackoff(initial, max time.Duration) *backoff {
	return &backoff{initial: initial, max: max}
}

func (b *backoff) next() time.Duration {
	if b.cur == 0 {
		b.cur = b.initial
	} else {
		b.cur = min(b.cur*2, b.max)
	}
	half := b.cur / 2
	return half + rand.N(b.cur-half+1)
}

func (b *backoff) reset() { b.cur = 0 }

// sleep pauses for d and reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
