package natsconn

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// settleMsg records how it was settled.
type settleMsg struct {
	jetstream.Msg
	calls []string
	fail  error
}

func (m *settleMsg) Subject() string { return "runner.test.msg" }
func (m *settleMsg) Ack() error      { m.calls = append(m.calls, "ack"); return m.fail }
func (m *settleMsg) NakWithDelay(d time.Duration) error {
	m.calls = append(m.calls, "nak "+d.String())
	return m.fail
}
func (m *settleMsg) TermWithReason(r string) error {
	m.calls = append(m.calls, "term "+r)
	return m.fail
}

func TestSettleEachOutcome(t *testing.T) {
	const consumer = "settle-test"
	s := newSettler(consumer, discardLogger())
	long := strings.Repeat("x", maxTermReason+1)
	for _, tc := range []struct {
		o    Outcome
		want string
	}{
		{Written(), "ack"},
		{Skipped("version", nil), "ack"},
		{Retry(3*time.Second, errDown), "nak 3s"},
		{Retry(0, errDown), "nak 5s"},
		// The advisory carries the reason word only: the error can quote the message's data.
		{Terminated("decode", errors.New("bad json: symbol SECRET")), "term decode"},
		{Terminated(long, nil), "term terminated"},
		{Terminated("bad symbol AAPL", nil), "term terminated"},
		{Terminated("too_many_items", nil), "term too_many_items"},
		{Terminated("", errors.New("x")), "term terminated"},
		{Outcome{}, "nak 5s"},
	} {
		m := &settleMsg{}
		s.settle(m, tc.o)
		if len(m.calls) != 1 || m.calls[0] != tc.want {
			t.Errorf("%v settled as %v, want %q", tc.o, m.calls, tc.want)
		}
	}
	for kind, want := range map[string]float64{"written": 1, "skipped": 1, "retry": 2, "terminated": 5, "unset": 1} {
		if got := testutil.ToFloat64(messagesSettledTotal.WithLabelValues(consumer, kind)); got != want {
			t.Errorf("%s counted %v, want %v", kind, got, want)
		}
	}

	failing := &settleMsg{fail: errors.New("connection closed")}
	s.settle(failing, Written())
	if got := testutil.ToFloat64(settleErrorsTotal.WithLabelValues(consumer)); got != 1 {
		t.Errorf("settle errors %v, want 1", got)
	}
}

func TestSettleBatchLeavesNoMessageUnsettled(t *testing.T) {
	s := newSettler("settle-batch-test", discardLogger())
	msgs := []jetstream.Msg{&settleMsg{}, &settleMsg{}, &settleMsg{}}
	s.settleBatch(msgs, []Outcome{Written(), Terminated("decode", nil)})
	want := []string{"ack", "term decode", "nak 5s"}
	for i, m := range msgs {
		if c := m.(*settleMsg).calls; len(c) != 1 || c[0] != want[i] {
			t.Errorf("message %d settled %v, want %q", i, c, want[i])
		}
	}
	extra := []jetstream.Msg{&settleMsg{}}
	s.settleBatch(extra, []Outcome{Written(), Written()})
	if c := extra[0].(*settleMsg).calls; len(c) != 1 || c[0] != "ack" {
		t.Errorf("settled %v", c)
	}
}

// terminatedAdvisories collects the server's MSG_TERMINATED advisories for
// the test consumer.
func terminatedAdvisories(t *testing.T, h *harness) func() []string {
	t.Helper()
	var mu sync.Mutex
	var reasons []string
	sub, err := h.conn.Conn.Subscribe("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED."+testStream+"."+testConsumer, func(m *nats.Msg) {
		var a struct {
			Reason string `json:"reason"`
		}
		if json.Unmarshal(m.Data, &a) == nil {
			mu.Lock()
			reasons = append(reasons, a.Reason)
			mu.Unlock()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), reasons...)
	}
}

// outcomeFor answers each payload: "retry" is retried once, then written.
type outcomeFor struct {
	mu    sync.Mutex
	seen  map[string]int
	total atomic.Int64
}

func (o *outcomeFor) decide(payload string) Outcome {
	o.mu.Lock()
	o.seen[payload]++
	n := o.seen[payload]
	o.mu.Unlock()
	o.total.Add(1)
	switch payload {
	case "skipped":
		return Skipped("version", nil)
	case "retry":
		if n == 1 {
			return Retry(100*time.Millisecond, errDown)
		}
		return Written()
	case "terminated":
		return Terminated("decode", errors.New("bad json"))
	default:
		return Written()
	}
}

func (o *outcomeFor) count(payload string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.seen[payload]
}

func publishPayloads(t *testing.T, h *harness, payloads ...string) {
	t.Helper()
	for _, p := range payloads {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := h.js.Publish(ctx, "runner.test.msg", []byte(p))
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
}

// assertSettledOnce waits until each payload was handled, retry twice, then
// checks nothing comes again and the termination reached the server.
func assertSettledOnce(t *testing.T, h *harness, dec *outcomeFor, advisories func() []string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for dec.count("retry") < 2 || len(advisories()) < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("retry handled %d times, advisories %v", dec.count("retry"), advisories())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The server's ack wait is 30 s, so an unsettled message would not come
	// back within the test: read the consumer's counts instead.
	time.Sleep(200 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := h.js.Consumer(ctx, testStream, testConsumer)
	if err != nil {
		t.Fatal(err)
	}
	info, err := c.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.NumAckPending != 0 || info.NumPending != 0 || info.NumRedelivered != 0 {
		t.Fatalf("ack pending %d, pending %d, redelivered %d: want every message settled", info.NumAckPending, info.NumPending, info.NumRedelivered)
	}
	for _, p := range []string{"written", "skipped", "terminated"} {
		if n := dec.count(p); n != 1 {
			t.Errorf("%s handled %d times, want 1", p, n)
		}
	}
	if got := advisories(); len(got) != 1 || got[0] != "decode" {
		t.Errorf("termination advisories %v", got)
	}
}

func TestProcessSettlesFromOutcomes(t *testing.T) {
	ts := startTestServer(t)
	dec := &outcomeFor{seen: map[string]int{}}
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.Process = func(_ context.Context, msg jetstream.Msg) Outcome { return dec.decide(string(msg.Data())) }
	})
	advisories := terminatedAdvisories(t, h)
	publishPayloads(t, h, "written", "skipped", "retry", "terminated")
	assertSettledOnce(t, h, dec, advisories)
}

func TestProcessBatchSettlesFromOutcomes(t *testing.T) {
	ts := startTestServer(t)
	dec := &outcomeFor{seen: map[string]int{}}
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchLinger = 20 * time.Millisecond
		c.ProcessBatch = func(_ context.Context, msgs []jetstream.Msg) []Outcome {
			out := make([]Outcome, len(msgs))
			for i, m := range msgs {
				out[i] = dec.decide(string(m.Data()))
			}
			return out
		}
	})
	advisories := terminatedAdvisories(t, h)
	publishPayloads(t, h, "written", "skipped", "retry", "terminated")
	assertSettledOnce(t, h, dec, advisories)
}

func TestRunnerConfigNeedsExactlyOneHandler(t *testing.T) {
	process := func(context.Context, jetstream.Msg) Outcome { return Written() }
	batch := func(context.Context, []jetstream.Msg) []Outcome { return nil }
	for name, cfg := range map[string]RunnerConfig{
		"none":                {},
		"process and batch":   {Process: process, ProcessBatch: batch},
		"process and handler": {Process: process, Handler: func(context.Context, jetstream.Msg) {}},
	} {
		cfg.Stream = testStream
		cfg.Consumer = jetstream.ConsumerConfig{Durable: testConsumer}
		if err := cfg.applyDefaults(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	finite := RunnerConfig{Stream: testStream, Consumer: jetstream.ConsumerConfig{Durable: testConsumer, MaxDeliver: 3}, Process: process}
	if err := finite.applyDefaults(); err == nil {
		t.Error("Process with a finite MaxDeliver accepted: a Retry would be dropped once the budget is spent")
	}
	cfg := RunnerConfig{Stream: testStream, Consumer: jetstream.ConsumerConfig{Durable: testConsumer}, ProcessBatch: batch}
	if err := cfg.applyDefaults(); err != nil || cfg.BatchSize != DefaultBatchSize {
		t.Fatalf("ProcessBatch alone: %v, batch size %d", err, cfg.BatchSize)
	}
}
