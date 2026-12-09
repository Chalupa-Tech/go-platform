package natsconn

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
)

// batchLog keeps what a BatchHandler saw: each batch's size and every
// message's payload, in handling order.
type batchLog struct {
	mu      sync.Mutex
	sizes   []int
	payload []int
}

func (b *batchLog) handler(h *harness) func(context.Context, []jetstream.Msg) {
	return func(_ context.Context, msgs []jetstream.Msg) {
		b.mu.Lock()
		b.sizes = append(b.sizes, len(msgs))
		for _, m := range msgs {
			n, err := strconv.Atoi(string(m.Data()))
			if err != nil {
				n = -1
			}
			b.payload = append(b.payload, n)
		}
		b.mu.Unlock()
		for _, m := range msgs {
			_ = m.Ack()
		}
		h.got.Add(int64(len(msgs)))
	}
}

func (b *batchLog) snapshot() ([]int, []int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]int(nil), b.sizes...), append([]int(nil), b.payload...)
}

// newBatchHarness runs the harness in batch mode; mutate may change the rest.
func newBatchHarness(t *testing.T, ts *testServer, log *batchLog, mutate func(*RunnerConfig)) *harness {
	t.Helper()
	var hp atomic.Pointer[harness]
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			for hp.Load() == nil {
				time.Sleep(time.Millisecond)
			}
			log.handler(hp.Load())(ctx, msgs)
		}
		c.BatchSize = 100
		c.BatchLinger = 50 * time.Millisecond
		if mutate != nil {
			mutate(c)
		}
	})
	hp.Store(h)
	return h
}

// publishNumbered publishes the payloads from, from+1, ... from+n-1 without
// waiting for each ack, so a backlog builds faster than the consumer drains it.
func (h *harness) publishNumbered(from, n int) {
	h.t.Helper()
	futures := make([]jetstream.PubAckFuture, 0, n)
	for i := from; i < from+n; i++ {
		f, err := h.js.PublishAsync("runner.test.msg", []byte(strconv.Itoa(i)))
		if err != nil {
			h.t.Fatalf("publish: %v", err)
		}
		futures = append(futures, f)
	}
	select {
	case <-h.js.PublishAsyncComplete():
	case <-time.After(10 * time.Second):
		h.t.Fatal("publishes not acknowledged")
	}
	for _, f := range futures {
		select {
		case <-f.Ok():
		case err := <-f.Err():
			h.t.Fatalf("publish: %v", err)
		}
	}
}

func TestBatchHandlesEachMessageOnceInOrder(t *testing.T) {
	ts := startTestServer(t)
	log := &batchLog{}
	h := newBatchHarness(t, ts, log, nil)
	const n = 1050
	h.publishNumbered(0, n)
	h.waitFor(n, 15*time.Second)

	sizes, payload := log.snapshot()
	if len(payload) != n {
		t.Fatalf("handled %d messages, want %d", len(payload), n)
	}
	for i, p := range payload {
		if p != i {
			t.Fatalf("message %d has payload %d: not handled once each in delivery order", i, p)
		}
	}
	largest := 0
	for _, s := range sizes {
		if s > 100 {
			t.Fatalf("batch of %d, over BatchSize 100", s)
		}
		largest = max(largest, s)
	}
	if largest < 2 {
		t.Fatalf("largest batch %d: messages were not batched (%d batches)", largest, len(sizes))
	}
	if n := len(h.rec.snapshot()); n != 0 {
		h.rec.log(t)
		t.Fatalf("healthy run saw %d errors", n)
	}
}

// A batch that cannot fill is handed over after BatchLinger.
func TestBatchLingerHandsOverPartialBatch(t *testing.T) {
	ts := startTestServer(t)
	log := &batchLog{}
	h := newBatchHarness(t, ts, log, nil)
	start := time.Now()
	h.publishNumbered(0, 3)
	h.waitFor(3, 5*time.Second)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("partial batch took %s", d)
	}
	sizes, _ := log.snapshot()
	if len(sizes) > 3 {
		t.Fatalf("%d batches for 3 messages", len(sizes))
	}
}

func TestBatchRecreatesDeletedConsumer(t *testing.T) {
	ts := startTestServer(t)
	log := &batchLog{}
	h := newBatchHarness(t, ts, log, nil)
	h.publishNumbered(0, 5)
	h.waitFor(5, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.js.DeleteConsumer(ctx, testStream, testConsumer); err != nil {
		t.Fatalf("delete consumer: %v", err)
	}
	waitUntil(t, 5*time.Second, func() bool { return h.recreate.Load() > 0 }, "consumer recreated")

	// Consumption goes on after the recreation (the new consumer may also
	// replay the first five: DeliverAll on a limits stream).
	h.publishNumbered(5, 5)
	h.waitFor(10, 5*time.Second)
	if h.rec.count(ClassTerminal) == 0 {
		h.rec.log(t)
		t.Fatal("deletion was not classed terminal")
	}
	h.assertBounded()
}

func TestBatchNoBatchAfterCancel(t *testing.T) {
	ts := startTestServer(t)
	var hp atomic.Pointer[harness]
	var batches atomic.Int64
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchSize = 5
		c.BatchLinger = 20 * time.Millisecond
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			batches.Add(1)
			hp.Load().cancel()
			time.Sleep(100 * time.Millisecond) // let more messages arrive
		}
	})
	hp.Store(h)
	h.publishNumbered(0, 20)
	select {
	case err := <-h.done:
		h.done <- err
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not stop")
	}
	if n := batches.Load(); n != 1 {
		t.Fatalf("%d batches ran, want 1: a batch started after cancel", n)
	}
}

// Run returns only once an admitted batch has finished.
func TestBatchRunWaitsForAdmittedBatch(t *testing.T) {
	ts := startTestServer(t)
	started := make(chan struct{})
	var finished atomic.Bool
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchLinger = 10 * time.Millisecond
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			close(started)
			time.Sleep(300 * time.Millisecond)
			finished.Store(true)
		}
	})
	h.publishNumbered(0, 1)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("batch not started")
	}
	h.cancel()
	select {
	case err := <-h.done:
		h.done <- err
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not stop")
	}
	if !finished.Load() {
		t.Fatal("Run returned while a batch was still being handled")
	}
}

// A Nakked batch is delivered again and handled.
func TestBatchNakRedelivers(t *testing.T) {
	ts := startTestServer(t)
	var hp atomic.Pointer[harness]
	var calls atomic.Int64
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchLinger = 20 * time.Millisecond
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			if calls.Add(1) == 1 {
				for _, m := range msgs {
					_ = m.Nak()
				}
				return
			}
			for _, m := range msgs {
				_ = m.Ack()
			}
			hp.Load().got.Add(int64(len(msgs)))
		}
	})
	hp.Store(h)
	h.publishNumbered(0, 4)
	h.waitFor(4, 5*time.Second)
	if calls.Load() < 2 {
		t.Fatalf("%d calls, want the Nakked batch handled again", calls.Load())
	}
}

func TestBatchConfig(t *testing.T) {
	batch := func(context.Context, []jetstream.Msg) {}
	single := func(context.Context, jetstream.Msg) {}
	durable := jetstream.ConsumerConfig{Durable: "d"}
	bad := map[string]RunnerConfig{
		"both handlers":              {Stream: "S", Consumer: durable, Handler: single, BatchHandler: batch},
		"negative size":              {Stream: "S", Consumer: durable, BatchHandler: batch, BatchSize: -1},
		"negative linger":            {Stream: "S", Consumer: durable, BatchHandler: batch, BatchLinger: -time.Second},
		"max ack pending below size": {Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", MaxAckPending: 10}, BatchHandler: batch, BatchSize: 50},
	}
	for name, cfg := range bad {
		t.Run(name, func(t *testing.T) {
			if err := cfg.applyDefaults(); err == nil {
				t.Fatal("want a config error")
			}
		})
	}

	cfg := RunnerConfig{Stream: "S", Consumer: durable, BatchHandler: batch}
	if err := cfg.applyDefaults(); err != nil {
		t.Fatalf("valid config refused: %v", err)
	}
	if cfg.BatchSize != DefaultBatchSize || cfg.BatchLinger != DefaultBatchLinger || cfg.PullMaxMessages != DefaultBatchSize {
		t.Fatalf("defaults: size %d linger %s pull %d", cfg.BatchSize, cfg.BatchLinger, cfg.PullMaxMessages)
	}
	for _, m := range []int{-1, 0, 500, 1000} {
		c := RunnerConfig{Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", MaxAckPending: m}, BatchHandler: batch}
		if err := c.applyDefaults(); err != nil {
			t.Fatalf("MaxAckPending %d refused: %v", m, err)
		}
	}
	kept := RunnerConfig{Stream: "S", Consumer: durable, BatchHandler: batch, BatchSize: 20, PullMaxMessages: 7}
	if err := kept.applyDefaults(); err != nil || kept.PullMaxMessages != 7 {
		t.Fatalf("PullMaxMessages set by the caller: got %d, %v", kept.PullMaxMessages, err)
	}
}

// One span per batch, a root linked to each publisher's trace, with the size.
func TestBatchSpanLinksPublishers(t *testing.T) {
	rec := withRecorder(t)
	ts := startTestServer(t)
	done := make(chan int, 4)
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchLinger = 200 * time.Millisecond
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			for _, m := range msgs {
				_ = m.Ack()
			}
			done <- len(msgs)
		}
	})

	traces := map[string]bool{}
	for i := 0; i < 3; i++ {
		ctx, pub := StartPublish(context.Background(), "runner.test")
		msg := nats.NewMsg("runner.test.msg")
		msg.Data = []byte(strconv.Itoa(i))
		Inject(ctx, msg)
		pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := h.js.PublishMsg(pctx, msg); err != nil {
			t.Fatal(err)
		}
		cancel()
		pub.End()
		traces[pub.SpanContext().TraceID().String()] = true
	}
	total := 0
	for total < 3 {
		select {
		case n := <-done:
			total += n
		case <-time.After(5 * time.Second):
			t.Fatal("messages not handled")
		}
	}
	h.cancel()

	waitUntil(t, 5*time.Second, func() bool {
		linked, sized := 0, 0
		for _, s := range rec.Ended() {
			if s.Name() != "process "+testStream {
				continue
			}
			if s.Parent().IsValid() {
				t.Fatal("batch span has a parent")
			}
			for _, l := range s.Links() {
				if traces[l.SpanContext.TraceID().String()] {
					linked++
				}
			}
			for _, a := range s.Attributes() {
				if a.Key == attribute.Key("messaging.batch.message_count") {
					sized += int(a.Value.AsInt64())
				}
			}
		}
		return linked == 3 && sized == 3
	}, "batch spans link all three publishers and count three messages")
}

// A message whose ack wait runs out while its batch lingers is delivered
// again; the batch holds it once, as its newest delivery.
func TestBatchHoldsOneDeliveryPerSequence(t *testing.T) {
	ts := startTestServer(t)
	log := &batchLog{}
	var redelivered atomic.Int64
	var hp atomic.Pointer[harness]
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchSize = 100
		c.BatchLinger = 1500 * time.Millisecond
		c.Consumer.AckWait = 300 * time.Millisecond
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			for _, m := range msgs {
				if md, err := m.Metadata(); err == nil && md.NumDelivered > 1 {
					redelivered.Add(1)
				}
			}
			log.handler(hp.Load())(ctx, msgs)
		}
	})
	hp.Store(h)
	h.publishNumbered(0, 3)
	h.waitFor(3, 5*time.Second)
	time.Sleep(200 * time.Millisecond)

	sizes, payload := log.snapshot()
	if len(sizes) == 0 || sizes[0] != 3 {
		t.Fatalf("first batch sizes %v, want one batch of 3", sizes)
	}
	for i, p := range payload[:3] {
		if p != i {
			t.Fatalf("payloads %v: order not kept", payload)
		}
	}
	if redelivered.Load() == 0 {
		t.Fatal("no redelivery reached the batch: the test did not exercise an expired ack wait")
	}
}

// Shutdown does not wait for a partial batch's linger.
func TestBatchCancelDoesNotWaitForLinger(t *testing.T) {
	ts := startTestServer(t)
	var called atomic.Int64
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchLinger = time.Minute
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) { called.Add(1) }
	})
	h.publishNumbered(0, 1)
	time.Sleep(300 * time.Millisecond) // the message is in a lingering batch
	start := time.Now()
	h.cancel()
	select {
	case err := <-h.done:
		h.done <- err
	case <-time.After(5 * time.Second):
		t.Fatal("runner waited for the linger")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("stop took %s", d)
	}
	if called.Load() != 0 {
		t.Fatal("a lingering batch was handled after cancel")
	}
}

// fakeMsg is a jetstream.Msg with only its metadata.
type fakeMsg struct {
	jetstream.Msg
	seq, delivered uint64
	bad            bool
}

func (f fakeMsg) Metadata() (*jetstream.MsgMetadata, error) {
	if f.bad {
		return nil, jetstream.ErrNotJSMessage
	}
	return &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: f.seq}, NumDelivered: f.delivered}, nil
}

func TestLatestDeliveries(t *testing.T) {
	in := []jetstream.Msg{
		fakeMsg{seq: 1, delivered: 1}, fakeMsg{seq: 2, delivered: 1}, fakeMsg{bad: true},
		fakeMsg{seq: 1, delivered: 2}, fakeMsg{seq: 3, delivered: 1}, fakeMsg{bad: true},
	}
	out := latestDeliveries(in)
	want := []fakeMsg{{seq: 1, delivered: 2}, {seq: 2, delivered: 1}, {bad: true}, {seq: 3, delivered: 1}, {bad: true}}
	if len(out) != len(want) {
		t.Fatalf("got %d messages, want %d", len(out), len(want))
	}
	for i, m := range out {
		if m.(fakeMsg) != want[i] {
			t.Fatalf("message %d: got %+v, want %+v", i, m, want[i])
		}
	}
}

func TestPullAboveMaxRequestBatchRefused(t *testing.T) {
	batch := func(context.Context, []jetstream.Msg) {}
	// A pull the caller chose above the limit: refused.
	c := RunnerConfig{Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", MaxRequestBatch: 100}, BatchHandler: batch, BatchSize: 200, PullMaxMessages: 150}
	if err := c.applyDefaults(); err == nil {
		t.Fatal("an explicit pull of 150 over MaxRequestBatch 100: want a config error")
	}
	// A pull derived from BatchSize: capped, and a batch fills across pulls.
	c = RunnerConfig{Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", MaxRequestBatch: 100}, BatchHandler: batch, BatchSize: 200}
	if err := c.applyDefaults(); err != nil || c.PullMaxMessages != 100 {
		t.Fatalf("derived pull over MaxRequestBatch 100: got %d, %v; want capped at 100", c.PullMaxMessages, err)
	}
	c = RunnerConfig{Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", MaxRequestBatch: 100}, BatchHandler: batch, BatchSize: 200, PullMaxMessages: 100}
	if err := c.applyDefaults(); err != nil {
		t.Fatalf("pull 100 within MaxRequestBatch 100 refused: %v", err)
	}
}

// A batch size above the caller's MaxRequestBatch still consumes, its
// batches filled across pulls.
func TestBatchFillsAcrossCappedPulls(t *testing.T) {
	ts := startTestServer(t)
	log := &batchLog{}
	h := newBatchHarness(t, ts, log, func(c *RunnerConfig) {
		c.BatchSize = 40
		c.BatchLinger = 300 * time.Millisecond
		c.Consumer.MaxRequestBatch = 15
	})
	h.publishNumbered(0, 80)
	h.waitFor(80, 10*time.Second)
	sizes, _ := log.snapshot()
	largest := 0
	for _, n := range sizes {
		largest = max(largest, n)
	}
	if largest <= 15 {
		t.Fatalf("largest batch %d: batches did not fill across pulls of 15", largest)
	}
}

// A server whose max_request_batch is below the pull size: the derived pull
// is capped at it, in batch and in single-message mode, and consumption works.
func TestPullCappedAtServerMaxRequestBatch(t *testing.T) {
	for _, batched := range []bool{true, false} {
		t.Run(fmt.Sprintf("batched=%v", batched), func(t *testing.T) {
			ts := &testServer{t: t, store: t.TempDir(), limits: server.JSLimitOpts{MaxRequestBatch: 50}}
			ts.start()
			t.Cleanup(ts.stop)
			var h *harness
			if batched {
				h = newBatchHarness(t, ts, &batchLog{}, nil)
			} else {
				h = newHarness(t, ts, nil)
			}
			h.publishNumbered(0, 120)
			h.waitFor(120, 10*time.Second)
		})
	}
}

func TestPullSize(t *testing.T) {
	limit := func(m int) *jetstream.ConsumerInfo {
		return &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{MaxRequestBatch: m}}
	}
	cases := []struct {
		requested int
		derived   bool
		info      *jetstream.ConsumerInfo
		want      int
		wantErr   bool
	}{
		{0, false, nil, jetstream.DefaultMaxMessages, false},
		{0, false, limit(50), 50, false},
		{500, true, limit(50), 50, false},
		{500, false, limit(50), 0, true},
		{40, false, limit(50), 40, false},
		{10, false, limit(0), 10, false},
		{-1, false, nil, jetstream.DefaultMaxMessages, false},
		{-1, false, limit(50), 50, false},
	}
	for i, c := range cases {
		got, err := pullSize(c.requested, c.derived, 30*time.Second, 0, c.info)
		if (err != nil) != c.wantErr || got != c.want {
			t.Errorf("case %d: pullSize(%d, %v) = %d, %v; want %d, error %v", i, c.requested, c.derived, got, err, c.want, c.wantErr)
		}
		if err != nil && !errors.Is(err, jetstream.ErrInvalidOption) {
			t.Errorf("case %d: %v is not a configuration error", i, err)
		}
	}
}

func TestBatchRefusesFiniteMaxDeliver(t *testing.T) {
	c := RunnerConfig{Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", MaxDeliver: 3}, BatchHandler: func(context.Context, []jetstream.Msg) {}}
	if err := c.applyDefaults(); err == nil {
		t.Fatal("batch mode with MaxDeliver 3: want a config error")
	}
}

func TestPullExpiryAboveMaxRequestExpires(t *testing.T) {
	info := &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{MaxRequestExpires: 10 * time.Second}}
	if _, err := pullSize(0, true, 30*time.Second, 0, info); !errors.Is(err, jetstream.ErrInvalidOption) {
		t.Fatalf("expiry 30s over a 10s limit: got %v, want a configuration error", err)
	}
	if _, err := pullSize(0, true, 10*time.Second, 0, info); err != nil {
		t.Fatalf("expiry at the limit refused: %v", err)
	}
	c := RunnerConfig{Stream: "S", Consumer: jetstream.ConsumerConfig{Durable: "d", MaxRequestExpires: 10 * time.Second}, Handler: func(context.Context, jetstream.Msg) {}}
	if err := c.applyDefaults(); err == nil {
		t.Fatal("default PullExpiry 30s over MaxRequestExpires 10s: want a config error")
	}
}

// A server whose MaxAckPending is below BatchSize gives an omitted limit that
// value: Run stops with a configuration error instead of lingering on every batch.
func TestBatchRefusesEffectiveMaxAckPendingBelowBatchSize(t *testing.T) {
	info := &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{MaxAckPending: 10}}
	if _, err := pullSize(0, true, 30*time.Second, 100, info); !errors.Is(err, jetstream.ErrInvalidOption) {
		t.Fatalf("got %v, want a configuration error", err)
	}
	if _, err := pullSize(0, true, 30*time.Second, 0, info); err != nil {
		t.Fatalf("single-message mode refused: %v", err)
	}

	ts := &testServer{t: t, store: t.TempDir(), limits: server.JSLimitOpts{MaxAckPending: 10}}
	ts.start()
	t.Cleanup(ts.stop)
	h := newBatchHarness(t, ts, &batchLog{}, nil)
	select {
	case err := <-h.done:
		h.done <- err
		if !errors.Is(err, jetstream.ErrInvalidOption) {
			t.Fatalf("Run returned %v, want a configuration error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept going with an effective MaxAckPending below BatchSize")
	}
}

// The connection closes while a batch is being handled and the consume loop
// waits to hand over more: no further batch starts, and Run reports the close.
func TestBatchConnectionClosedWhileBusy(t *testing.T) {
	ts := startTestServer(t)
	started := make(chan struct{}, 10)
	var calls atomic.Int64
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchSize = 2
		c.BatchLinger = 10 * time.Millisecond
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			calls.Add(1)
			started <- struct{}{}
			time.Sleep(time.Second)
		}
	})
	h.publishNumbered(0, 10)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("no batch started")
	}
	time.Sleep(100 * time.Millisecond) // the queue fills and consume blocks on it
	h.conn.Close()
	select {
	case err := <-h.done:
		h.done <- err
		if !errors.Is(err, ErrConnClosed) {
			t.Fatalf("Run returned %v, want ErrConnClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept going on a closed connection")
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("%d batches ran, want 1: a batch started on a closed connection", n)
	}
}

// The handler closes the connection as its batch ends, with the next batch
// already queued: it is not admitted, before the watcher's next look.
func TestBatchNotAdmittedAfterClose(t *testing.T) {
	ts := startTestServer(t)
	var hp atomic.Pointer[harness]
	var calls atomic.Int64
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchSize = 2
		c.BatchLinger = 10 * time.Millisecond
		c.BatchHandler = func(ctx context.Context, msgs []jetstream.Msg) {
			if calls.Add(1) == 1 {
				time.Sleep(200 * time.Millisecond) // the next batch is queued
				hp.Load().conn.Close()
			}
		}
	})
	hp.Store(h)
	h.publishNumbered(0, 10)
	select {
	case err := <-h.done:
		h.done <- err
		if !errors.Is(err, ErrConnClosed) {
			t.Fatalf("Run returned %v, want ErrConnClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept going on a closed connection")
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("%d batches ran, want 1: a queued batch started after Close", n)
	}
}
