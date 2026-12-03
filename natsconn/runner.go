package natsconn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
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
	// Handler processes one message and acks, naks or terms it. Required.
	// ctx carries the publisher's trace context and the runner's process span.
	Handler func(ctx context.Context, msg jetstream.Msg)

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
	// Zero keeps the nats.go default.
	PullMaxMessages int
	// PullExpiry and PullHeartbeat set the pull request's lifetime and idle
	// heartbeat. Two missed heartbeats end the iterator with ErrNoHeartbeat,
	// which is how a consumer that vanished without notice is noticed.
	// Defaults 30s and 5s; the heartbeat must be within 500ms-30s and at
	// most half the expiry.
	PullExpiry    time.Duration
	PullHeartbeat time.Duration

	// Test hooks.
	onError    func(ErrorClass, error)
	onRecreate func()
	onHealthy  func()
}

func (c *RunnerConfig) name() string {
	if c.Consumer.Durable != "" {
		return c.Consumer.Durable
	}
	return c.Consumer.Name
}

func (c *RunnerConfig) applyDefaults() error {
	if c.Stream == "" {
		return errors.New("natsconn: RunnerConfig.Stream is required")
	}
	if c.name() == "" {
		return errors.New("natsconn: RunnerConfig.Consumer needs Durable or Name")
	}
	if c.Handler == nil {
		return errors.New("natsconn: RunnerConfig.Handler is required")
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
func Run(ctx context.Context, js jetstream.JetStream, cfg RunnerConfig) error {
	if err := cfg.applyDefaults(); err != nil {
		return err
	}
	if js == nil {
		return errors.New("natsconn: Run needs a JetStream context")
	}
	r := &runner{
		cfg:     cfg,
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
	return r.run(ctx)
}

type runner struct {
	cfg      RunnerConfig
	js       jetstream.JetStream
	log      *slog.Logger
	metrics  runnerMetrics
	quietFor time.Duration
	tick     time.Duration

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
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.watch(ctx, giveUp)
	}()

	err := r.consume(ctx, parent)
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
// Handlers get hctx, which ends only with the caller's context.
func (r *runner) consume(ctx, hctx context.Context) error {
	iter, err := r.open(ctx, false)
	if err != nil || iter == nil {
		return err
	}
	defer func() { iter.Stop() }()
	r.log.Info("consume runner started")

	for {
		r.mu.Lock()
		r.waitingSince = time.Now()
		r.mu.Unlock()

		msg, err := iter.Next(jetstream.NextContext(ctx))
		sctx, span := hctx, trace.SpanFromContext(context.Background())
		if err == nil { // span first, so nothing runs between admission and the handler
			sctx, span = StartProcess(hctx, r.cfg.Destination, msg.Headers())
		}

		// Decide under the lock the watcher gives up under: either the
		// give-up came first and no handler starts (a message taken at that
		// moment is left unacked, for redelivery), or the handler is
		// admitted and runs to the end with the caller's context.
		r.mu.Lock()
		r.waitingSince = time.Time{}
		if ctx.Err() != nil {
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
	if r.cfg.PullMaxMessages > 0 {
		opts = append(opts, jetstream.PullMaxMessages(r.cfg.PullMaxMessages))
	}
	iter, err := cons.Messages(opts...)
	if err != nil {
		return nil, fmt.Errorf("opening message iterator: %w", err)
	}
	return iter, nil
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
		return fmt.Errorf("%w: %w", ErrConnClosed, err)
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
	return fmt.Errorf("%w after %s: %w", ErrRecoveryTimeout, failing.Round(time.Millisecond), err)
}

// healthy ends a failure, if one is under way.
func (r *runner) healthy() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.healthyLocked()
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
	r.cfg.Handler(ctx, msg)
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
