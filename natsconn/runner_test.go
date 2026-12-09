package natsconn

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	testStream   = "RUNNER_TEST"
	testConsumer = "runner-test"
	testSubject  = "runner.test.>"
)

// testServer is an embedded JetStream server reached in-process (the session
// sandbox, and some CI runners, cannot listen on a port). It can be stopped
// and restarted on the same store directory; clients reconnect through
// InProcessConn, which always reaches the current server.
type testServer struct {
	t     *testing.T
	store string
	mu    sync.Mutex
	srv   *server.Server
	// limits, if set, are the server's JetStream limits.
	limits server.JSLimitOpts
}

func startTestServer(t *testing.T) *testServer {
	t.Helper()
	ts := &testServer{t: t, store: t.TempDir()}
	ts.start()
	t.Cleanup(ts.stop)
	return ts
}

func (ts *testServer) start() {
	ts.t.Helper()
	srv, err := server.NewServer(&server.Options{
		JetStream:  true,
		StoreDir:   ts.store,
		DontListen: true,
		NoLog:      true,
		NoSigs:     true,

		JetStreamLimits: ts.limits,
	})
	if err != nil {
		ts.t.Fatalf("new server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		ts.t.Fatal("server not ready")
	}
	ts.mu.Lock()
	ts.srv = srv
	ts.mu.Unlock()
}

func (ts *testServer) stop() {
	ts.mu.Lock()
	srv := ts.srv
	ts.srv = nil
	ts.mu.Unlock()
	if srv != nil {
		srv.Shutdown()
		srv.WaitForShutdown()
	}
}

func (ts *testServer) current() *server.Server {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.srv
}

// InProcessConn implements nats.InProcessConnProvider.
func (ts *testServer) InProcessConn() (net.Conn, error) {
	srv := ts.current()
	if srv == nil {
		return nil, errors.New("test server is stopped")
	}
	return srv.InProcessConn()
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// connect opens a connection through Connect with fast reconnects for tests.
func connect(t *testing.T, ts *testServer) *Conn {
	t.Helper()
	c, err := Connect(nats.DefaultURL, t.Name(), discardLogger(),
		nats.InProcessServer(ts), nats.ReconnectWait(50*time.Millisecond))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func setupStream(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     testStream,
		Subjects: []string{testSubject},
		Storage:  jetstream.FileStorage,
	}); err != nil {
		t.Fatalf("create stream: %v", err)
	}
}

// recorder is the runner's error hook in tests: it keeps every error the
// runner saw, with its class, so a test can say which error a failure produced.
type recorder struct {
	mu   sync.Mutex
	errs []recordedErr
}

type recordedErr struct {
	class ErrorClass
	err   error
}

func (r *recorder) hook(class ErrorClass, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, recordedErr{class, err})
}

func (r *recorder) snapshot() []recordedErr {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedErr(nil), r.errs...)
}

func (r *recorder) log(t *testing.T) {
	t.Helper()
	for i, e := range r.snapshot() {
		t.Logf("error %d: class=%s err=%v", i+1, e.class, e.err)
	}
}

func (r *recorder) count(class ErrorClass) int {
	n := 0
	for _, e := range r.snapshot() {
		if e.class == class {
			n++
		}
	}
	return n
}

// harness runs a Runner in the background and counts delivered messages.
type harness struct {
	t        *testing.T
	conn     *Conn
	js       jetstream.JetStream
	rec      *recorder
	got      atomic.Int64
	done     chan error
	cancel   context.CancelFunc
	recreate atomic.Int64
	healthy  atomic.Int64
}

func newHarness(t *testing.T, ts *testServer, mutate func(*RunnerConfig)) *harness {
	t.Helper()
	conn := connect(t, ts)
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	setupStream(t, js)

	h := &harness{t: t, conn: conn, js: js, rec: &recorder{}, done: make(chan error, 1)}
	cfg := RunnerConfig{
		Stream: testStream,
		Consumer: jetstream.ConsumerConfig{
			Durable:       testConsumer,
			AckPolicy:     jetstream.AckExplicitPolicy,
			FilterSubject: testSubject,
		},
		Handler: func(ctx context.Context, msg jetstream.Msg) {
			_ = msg.Ack()
			h.got.Add(1)
		},
		Logger:         discardLogger(),
		PullExpiry:     2 * time.Second,
		PullHeartbeat:  500 * time.Millisecond,
		BackoffInitial: 20 * time.Millisecond,
		BackoffMax:     200 * time.Millisecond,
		MaxRecovery:    10 * time.Second,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	cfg.onError = h.rec.hook
	cfg.onRecreate = func() { h.recreate.Add(1) }
	cfg.onHealthy = func() { h.healthy.Add(1) }

	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	go func() { h.done <- Run(ctx, js, cfg) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-h.done:
			// Only that the runner stopped matters here; its stop error is not asserted.
			_ = err
		case <-time.After(5 * time.Second):
			t.Error("runner did not stop after cancel")
		}
	})
	return h
}

func (h *harness) publish(n int) {
	h.t.Helper()
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := h.js.Publish(ctx, "runner.test.msg", []byte("x"))
		cancel()
		if err != nil {
			h.t.Fatalf("publish: %v", err)
		}
	}
}

func (h *harness) waitFor(n int64, within time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if h.got.Load() >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.rec.log(h.t)
	h.t.Fatalf("got %d messages, want %d within %s", h.got.Load(), n, within)
}

// maxErrors bounds how many errors a recovery may take: a hot loop produces
// thousands in the same window.
const maxErrors = 30

func (h *harness) assertBounded() {
	h.t.Helper()
	if n := len(h.rec.snapshot()); n > maxErrors {
		h.rec.log(h.t)
		h.t.Fatalf("runner saw %d errors, want at most %d (hot loop?)", n, maxErrors)
	}
}

func TestRunnerConsumes(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(5)
	h.waitFor(5, 5*time.Second)
	if n := len(h.rec.snapshot()); n != 0 {
		h.rec.log(t)
		t.Fatalf("healthy run saw %d errors", n)
	}
}

// The phase-19 incident: the consumer is deleted under a live iterator.
func TestRunnerRecreatesDeletedConsumer(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.js.DeleteConsumer(ctx, testStream, testConsumer); err != nil {
		t.Fatalf("delete consumer: %v", err)
	}

	// Wait for the runner to put the consumer back before publishing, so the
	// test also shows that the new consumer starts from the stream's state.
	deadline := time.Now().Add(5 * time.Second)
	for h.recreate.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	h.publish(3)
	h.waitFor(4, 5*time.Second)

	h.rec.log(t)
	if h.recreate.Load() == 0 {
		t.Fatal("runner did not recreate the consumer")
	}
	if h.rec.count(ClassTerminal) == 0 {
		t.Fatal("deletion was not classed terminal")
	}
	h.assertBounded()
}

// The server stops and comes back on the same port and store: the client
// reconnects and consumption resumes without a spin while it was away.
func TestRunnerServerRestart(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ts.stop()
	time.Sleep(time.Second)
	ts.start()

	deadline := time.Now().Add(10 * time.Second)
	for !h.conn.Connected() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !h.conn.Connected() {
		t.Fatal("client did not reconnect")
	}
	h.publish(3)
	h.waitFor(4, 10*time.Second)
	h.rec.log(t)
	h.assertBounded()
}

// The server drops the client's connection; the client reconnects on its own.
func TestRunnerServerDropsConnection(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	id, err := h.conn.GetClientID()
	if err != nil {
		t.Fatalf("client id: %v", err)
	}
	if err := ts.current().DisconnectClientByID(id); err != nil {
		t.Fatalf("disconnect client: %v", err)
	}
	time.Sleep(200 * time.Millisecond)

	h.publish(3)
	h.waitFor(4, 10*time.Second)
	h.rec.log(t)
	h.assertBounded()
}

// The client's own connection is closed for good: nothing can recover, so the
// runner returns at once instead of retrying for MaxRecovery.
func TestRunnerConnectionClosed(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	start := time.Now()
	h.conn.Close()
	select {
	case err := <-h.done:
		h.done <- err // let cleanup see it
		h.rec.log(t)
		if err == nil {
			t.Fatal("runner returned nil after the connection closed")
		}
		if !errors.Is(err, ErrConnClosed) {
			t.Fatalf("runner error = %v, want ErrConnClosed", err)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("runner took %s to give up on a closed connection", d)
		}
	case <-time.After(5 * time.Second):
		h.rec.log(t)
		t.Fatal("runner kept going on a closed connection")
	}
	h.assertBounded()
}

// Recovery that never succeeds ends after MaxRecovery with an error.
func TestRunnerGivesUpAfterMaxRecovery(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, func(c *RunnerConfig) { c.MaxRecovery = time.Second })
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Without its stream the consumer cannot be recreated.
	if err := h.js.DeleteStream(ctx, testStream); err != nil {
		t.Fatalf("delete stream: %v", err)
	}

	start := time.Now()
	select {
	case err := <-h.done:
		h.done <- err
		h.rec.log(t)
		if !errors.Is(err, ErrRecoveryTimeout) {
			t.Fatalf("runner error = %v, want ErrRecoveryTimeout", err)
		}
		if d := time.Since(start); d < 900*time.Millisecond || d > 4*time.Second {
			t.Fatalf("runner gave up after %s, want about MaxRecovery (1s)", d)
		}
	case <-time.After(10 * time.Second):
		h.rec.log(t)
		t.Fatal("runner never gave up")
	}
	h.assertBounded()
}

func TestRunnerStopsOnCancel(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(1)
	h.waitFor(1, 5*time.Second)
	h.cancel()
	select {
	case err := <-h.done:
		h.done <- err
		if err != nil {
			t.Fatalf("runner returned %v on cancel, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not stop on cancel")
	}
}

func TestRunnerConfigValidation(t *testing.T) {
	ctx := context.Background()
	cases := map[string]RunnerConfig{
		"no stream":                  {Consumer: jetstream.ConsumerConfig{Durable: "d"}, Handler: func(context.Context, jetstream.Msg) {}},
		"no durable":                 {Stream: "S", Handler: func(context.Context, jetstream.Msg) {}},
		"no handler":                 {Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d"}},
		"heartbeat too short":        {Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d"}, Handler: func(context.Context, jetstream.Msg) {}, PullHeartbeat: 100 * time.Millisecond},
		"heartbeat over half expiry": {Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d"}, Handler: func(context.Context, jetstream.Msg) {}, PullHeartbeat: time.Second, PullExpiry: time.Second},
		"ack none":                   {Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", AckPolicy: jetstream.AckNonePolicy}, Handler: func(context.Context, jetstream.Msg) {}},
		"ack all":                    {Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", AckPolicy: jetstream.AckAllPolicy}, Handler: func(context.Context, jetstream.Msg) {}},
		"bad backoff":                {Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d"}, Handler: func(context.Context, jetstream.Msg) {}, BackoffInitial: time.Second, BackoffMax: time.Millisecond},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			if err := cfg.applyDefaults(); err == nil {
				t.Fatal("want a config error")
			}
		})
	}
	ok := RunnerConfig{Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d"}, Handler: func(context.Context, jetstream.Msg) {}}
	if err := ok.applyDefaults(); err != nil {
		t.Fatalf("valid config refused: %v", err)
	}
	if err := Run(ctx, nil, ok); err == nil {
		t.Fatal("Run with no JetStream context: want an error")
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		err  error
		want ErrorClass
	}{
		{nats.ErrTimeout, ClassTimeout},
		{context.DeadlineExceeded, ClassTimeout},
		{jetstream.ErrMsgIteratorClosed, ClassTerminal},
		{jetstream.ErrConsumerDeleted, ClassTerminal},
		{jetstream.ErrConsumerNotFound, ClassTerminal},
		{jetstream.ErrNoHeartbeat, ClassTerminal},
		{jetstream.ErrBadRequest, ClassTerminal},
		{errors.Join(jetstream.ErrMsgIteratorClosed, jetstream.ErrConnectionClosed), ClassClosed},
		{nats.ErrConnectionClosed, ClassClosed},
		{jetstream.ErrConnectionClosed, ClassClosed},
		{nats.ErrNoResponders, ClassTransient},
		{jetstream.ErrStreamNotFound, ClassTransient},
		{errors.New("something else"), ClassTransient},
	}
	for _, c := range cases {
		if got := classify(c.err); got != c.want {
			t.Errorf("classify(%v) = %s, want %s", c.err, got, c.want)
		}
	}
}

func TestBackoffCappedWithJitter(t *testing.T) {
	b := newBackoff(10*time.Millisecond, 80*time.Millisecond)
	var last time.Duration
	for i := 0; i < 20; i++ {
		d := b.next()
		if d <= 0 || d > 80*time.Millisecond {
			t.Fatalf("step %d: backoff %s outside (0, 80ms]", i, d)
		}
		last = d
	}
	if last < 40*time.Millisecond {
		t.Fatalf("backoff did not grow to the cap: %s", last)
	}
	b.reset()
	if d := b.next(); d > 10*time.Millisecond {
		t.Fatalf("after reset backoff = %s, want at most 10ms", d)
	}
}

// Reproduces phase-19's hot loop with the hand-written pattern the services
// use today: after the consumer is deleted, Next returns ErrConsumerDeleted
// once and then ErrMsgIteratorClosed at once, forever, so a loop that only
// logs and continues spins.
func TestHandWrittenLoopSpinsAfterDelete(t *testing.T) {
	ts := startTestServer(t)
	conn := connect(t, ts)
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		t.Fatal(err)
	}
	setupStream(t, js)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cons, err := js.CreateOrUpdateConsumer(ctx, testStream, jetstream.ConsumerConfig{
		Durable: testConsumer, AckPolicy: jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	iter, err := cons.Messages()
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Stop()
	// Take one message first, so the iterator has a live pull on the server
	// when the consumer goes. (Deleting before the first pull arrives gives
	// ErrNoHeartbeat after two missed heartbeats instead.)
	if _, err := js.Publish(ctx, "runner.test.msg", []byte("x")); err != nil {
		t.Fatal(err)
	}
	msg, err := iter.Next()
	if err != nil {
		t.Fatal(err)
	}
	_ = msg.Ack()
	if err := js.DeleteConsumer(ctx, testStream, testConsumer); err != nil {
		t.Fatal(err)
	}

	_, first := iter.Next()
	t.Logf("first error after delete: %v", first)
	if !errors.Is(first, jetstream.ErrConsumerDeleted) {
		t.Fatalf("first error = %v, want ErrConsumerDeleted", first)
	}
	start := time.Now()
	const calls = 10000
	for i := 0; i < calls; i++ {
		if _, err := iter.Next(); !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
			t.Fatalf("call %d: error = %v, want ErrMsgIteratorClosed", i, err)
		}
	}
	elapsed := time.Since(start)
	t.Logf("%d further Next calls returned ErrMsgIteratorClosed in %s", calls, elapsed)
	if elapsed > time.Second {
		t.Fatalf("Next blocked (%s for %d calls): no hot loop to reproduce", elapsed, calls)
	}
}

// The consumer is lost while the client is away (the server comes back with
// an empty store and the stream is recreated, as a publisher's start does), so
// no "consumer deleted" notice is ever sent. Missed heartbeats must surface it.
func TestRunnerConsumerLostWhileAway(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ts.stop()
	ts.store = t.TempDir()
	ts.start()
	deadline := time.Now().Add(10 * time.Second)
	for !h.conn.Connected() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	setupStream(t, h.js)

	h.publish(3)
	h.waitFor(4, 15*time.Second)
	h.rec.log(t)
	if h.recreate.Load() == 0 {
		t.Fatal("runner did not recreate the lost consumer")
	}
	h.assertBounded()
}

// While the server is down the iterator reports nothing (it blocks quietly
// through the reconnect), so Run must still give up after about MaxRecovery
// instead of waiting forever. Fails on a runner that only counts iterator
// errors.
func TestRunnerGivesUpWhileDisconnected(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, func(c *RunnerConfig) { c.MaxRecovery = time.Second })
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ts.stop()
	start := time.Now()
	select {
	case err := <-h.done:
		h.done <- err
		h.rec.log(t)
		if !errors.Is(err, ErrRecoveryTimeout) {
			t.Fatalf("runner error = %v, want ErrRecoveryTimeout", err)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("runner gave up after %s, want about MaxRecovery (1s)", d)
		}
	case <-time.After(10 * time.Second):
		h.rec.log(t)
		t.Fatal("runner stayed blocked with the server down")
	}
	h.assertBounded()
}

// An idle but healthy pull after a recovery (a whole quiet interval,
// connected, no missed heartbeat) ends the failure, so a later loss starts a
// fresh MaxRecovery budget. A second loss inside one interval continues the
// same failure: the iterator gives no earlier sign that the new pull is good.
func TestRunnerIdleHealthResetsBudget(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, func(c *RunnerConfig) { c.MaxRecovery = time.Second })
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	deleteAndWait := func(want int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := h.js.DeleteConsumer(ctx, testStream, testConsumer); err != nil {
			t.Fatalf("delete consumer: %v", err)
		}
		waitUntil(t, 5*time.Second, func() bool { return h.recreate.Load() >= want }, "recreation")
	}
	deleteAndWait(1)
	// Idle, connected and with heartbeats for longer than one check interval
	// (PullExpiry 2s) and longer than MaxRecovery.
	time.Sleep(3 * time.Second)
	deleteAndWait(2)

	select {
	case err := <-h.done:
		h.done <- err
		h.rec.log(t)
		t.Fatalf("runner returned %v after a second, separate loss", err)
	default:
	}
	h.publish(1)
	h.waitFor(2, 5*time.Second)
	h.assertBounded()
}

// An outage longer than the quiet interval (2s here) resumes delivery on the
// same iterator after the reconnect, with no consumer recreation: Run never
// splits a disconnect and its reconnect across two Next calls.
func TestRunnerResumesAfterLongOutage(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, nil)
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ts.stop()
	time.Sleep(3 * time.Second)
	ts.start()
	waitUntil(t, 10*time.Second, h.conn.Connected, "reconnect")

	start := time.Now()
	h.publish(1)
	h.waitFor(2, 5*time.Second)
	h.rec.log(t)
	t.Logf("delivered %s after the reconnect", time.Since(start).Round(time.Millisecond))
	if n := h.recreate.Load(); n != 0 {
		t.Fatalf("consumer recreated %d times; the iterator should resume by itself", n)
	}
	if n := h.rec.count(ClassTransient); n != 1 {
		t.Fatalf("outage counted %d times, want once", n)
	}
	h.assertBounded()
}

// A connection that keeps dropping and coming back between the watcher's
// ticks is never quiet for a whole interval, so the failure runs on and Run
// gives up after MaxRecovery.
func TestRunnerGivesUpOnFlappingConnection(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, func(c *RunnerConfig) { c.MaxRecovery = time.Second })
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
			}
			if id, err := h.conn.GetClientID(); err == nil {
				if srv := ts.current(); srv != nil {
					_ = srv.DisconnectClientByID(id)
				}
			}
		}
	}()

	select {
	case err := <-h.done:
		h.done <- err
		h.rec.log(t)
		if !errors.Is(err, ErrRecoveryTimeout) {
			t.Fatalf("runner error = %v, want ErrRecoveryTimeout", err)
		}
	case <-time.After(10 * time.Second):
		h.rec.log(t)
		t.Fatal("runner never gave up on a flapping connection")
	}
	h.assertBounded()
}

// Time spent backing off between failed consumer creations is not a healthy
// interval, however long and quiet: with the stream gone, Run gives up.
func TestRunnerBackoffIsNotHealth(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.MaxRecovery = 4 * time.Second
		c.BackoffInitial = 5 * time.Second // pauses of 2.5-5s, longer than the 2s quiet interval
		c.BackoffMax = 5 * time.Second
	})
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.js.DeleteStream(ctx, testStream); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-h.done:
		h.done <- err
		h.rec.log(t)
		if !errors.Is(err, ErrRecoveryTimeout) {
			t.Fatalf("runner error = %v, want ErrRecoveryTimeout", err)
		}
	case <-time.After(15 * time.Second):
		h.rec.log(t)
		t.Fatal("runner counted backoff as health and never gave up")
	}
}

// No handler starts after the context ends, even with messages buffered.
func TestRunnerNoHandlerAfterCancel(t *testing.T) {
	ts := startTestServer(t)
	var hp atomic.Pointer[harness]
	var handled atomic.Int64
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.PullMaxMessages = 10
		c.Handler = func(ctx context.Context, msg jetstream.Msg) {
			handled.Add(1)
			hp.Load().cancel()
			time.Sleep(100 * time.Millisecond) // let the buffer fill
		}
	})
	hp.Store(h)
	h.publish(10)
	select {
	case err := <-h.done:
		h.done <- err
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not stop")
	}
	if n := handled.Load(); n != 1 {
		t.Fatalf("%d handlers ran, want 1: handlers started after cancel", n)
	}
}

// A recovery that succeeds close to the deadline on an idle stream is not
// failed for lack of time to prove it: the verdict is awaited for one quiet
// interval past MaxRecovery. Here MaxRecovery (1s) is shorter than the quiet
// interval (2s), so the stream is idle and no message can end the failure.
func TestRunnerIdleRecoveryNearDeadline(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, func(c *RunnerConfig) { c.MaxRecovery = time.Second })
	h.publish(1)
	h.waitFor(1, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Purge first, so the recreated consumer (DeliverAll) has nothing to
	// replay and no delivery can end the failure.
	stream, err := h.js.Stream(ctx, testStream)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Purge(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.js.DeleteConsumer(ctx, testStream, testConsumer); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, func() bool { return h.recreate.Load() == 1 }, "recreation")
	time.Sleep(4 * time.Second)
	select {
	case err := <-h.done:
		h.done <- err
		h.rec.log(t)
		t.Fatalf("runner gave up on a recovered, idle consumer: %v", err)
	default:
	}
	if h.healthy.Load() == 0 {
		t.Fatal("the idle recovery was never judged healthy")
	}
	h.publish(1)
	h.waitFor(2, 5*time.Second)
}

// While a handler runs no Next is waiting, so an outage during the handler
// cannot be judged over by a quiet interval that elapses before the handler
// returns.
func TestRunnerHandlerIsNotAHealthyPull(t *testing.T) {
	ts := startTestServer(t)
	release := make(chan struct{})
	var hp atomic.Pointer[harness]
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = func(ctx context.Context, msg jetstream.Msg) {
			<-release
			_ = msg.Ack()
			hp.Load().got.Add(1)
		}
	})
	hp.Store(h)
	h.publish(1)
	time.Sleep(200 * time.Millisecond) // the handler is now blocked

	id, err := h.conn.GetClientID()
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.current().DisconnectClientByID(id); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, func() bool { return h.rec.count(ClassTransient) == 1 }, "outage counted")
	time.Sleep(3 * time.Second) // longer than the 2s quiet interval
	if n := h.healthy.Load(); n != 0 {
		t.Fatalf("judged healthy %d times while the handler was still running", n)
	}
	close(release)
	h.waitFor(1, 5*time.Second)
}

// Messages buffered before an outage are still handled during it, but they
// do not end the failure: with the server gone, Run still gives up.
func TestRunnerBufferedDeliveryIsNotRecovery(t *testing.T) {
	ts := startTestServer(t)
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.MaxRecovery = time.Second
		c.PullMaxMessages = 20
		inner := c.Handler
		c.Handler = func(ctx context.Context, msg jetstream.Msg) {
			time.Sleep(150 * time.Millisecond) // drain the buffer slowly, across the outage
			inner(ctx, msg)
		}
	})
	h.publish(20)
	h.waitFor(1, 5*time.Second)
	ts.stop()

	select {
	case err := <-h.done:
		h.done <- err
		h.rec.log(t)
		if !errors.Is(err, ErrRecoveryTimeout) {
			t.Fatalf("runner error = %v, want ErrRecoveryTimeout", err)
		}
		if n := h.got.Load(); n < 3 {
			t.Fatalf("only %d messages handled; the test needs buffered deliveries during the outage", n)
		}
		// Whether Run then hangs depends on whether the iterator's heartbeat
		// timer is still running; the fault itself is the cleared failure.
		if n := h.healthy.Load(); n != 0 {
			t.Fatalf("a buffered delivery during the outage was judged a recovery (%d times)", n)
		}
	case <-time.After(10 * time.Second):
		h.rec.log(t)
		t.Fatal("runner never gave up after buffered deliveries during an outage")
	}
}
