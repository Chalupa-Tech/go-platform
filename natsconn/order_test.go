package natsconn

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// newOpenRunner is a runner with just what open needs, so it can be called
// without the consume loop.
func newOpenRunner(t *testing.T) *runner {
	t.Helper()
	ts := startTestServer(t)
	js, err := jetstream.New(connect(t, ts).Conn)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	setupStream(t, js)
	cfg := RunnerConfig{
		Stream: testStream,
		Consumer: jetstream.ConsumerConfig{
			Durable:       t.Name(),
			AckPolicy:     jetstream.AckExplicitPolicy,
			FilterSubject: testSubject,
		},
		Handler: func(context.Context, jetstream.Msg) {},
		Logger:  discardLogger(),
	}
	if err := cfg.applyDefaults(); err != nil {
		t.Fatal(err)
	}
	return &runner{cfg: cfg, js: js, log: cfg.Logger, metrics: runnerMetricsFor(cfg.name())}
}

// open's doc comment: "recreate marks a recovery from a terminal error: it
// pauses first and is counted." So the first open neither pauses nor counts.
//
// The first open's pause step is an hour: an open that paused would outlast its
// context and return no iterator, with no bound on how fast the server has to
// answer. The recovery's bound is a lower one (the pause is drawn from the upper
// half of the step, see backoff), which a slow machine cannot break.
func TestOpenFirstOpenDoesNotPauseButRecoveryDoes(t *testing.T) {
	r := newOpenRunner(t)
	recoveries := func() float64 { return testutil.ToFloat64(r.metrics.recreation) }
	before := recoveries()

	r.backoff = newBackoff(time.Hour, time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	iter, err := r.open(ctx, false)
	if err != nil || iter == nil {
		t.Fatalf("first open: iter=%v err=%v, want an iterator without a backoff pause", iter, err)
	}
	iter.Stop()
	if n := recoveries() - before; n != 0 {
		t.Errorf("first open counted %v recoveries, want 0", n)
	}

	const step = 600 * time.Millisecond
	r.backoff = newBackoff(step, step)
	start := time.Now()
	iter, err = r.open(ctx, true)
	took := time.Since(start)
	if err != nil || iter == nil {
		t.Fatalf("recovery open: iter=%v err=%v", iter, err)
	}
	iter.Stop()
	if took < step/2 {
		t.Errorf("recovery open took %s, want at least %s of backoff first", took, step/2)
	}
	if n := recoveries() - before; n != 1 {
		t.Errorf("recovery counted %v times, want 1", n)
	}
}

// RunnerConfig.BatchHandler's doc, which ProcessBatch shares: "With more than
// one message unacked, delivery order is not handling order across failures: a
// redelivered message can arrive after later ones". The first of three messages
// is retried once: the other two are handled before it comes again.
//
// The retry delay is how long the two later messages have to be published and
// handled, which takes milliseconds.
func TestRetriedMessageIsHandledAfterLaterOnes(t *testing.T) {
	ts := startTestServer(t)
	var mu sync.Mutex
	var handled []string
	seen := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(handled)
	}
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchSize = 1
		c.ProcessBatch = func(_ context.Context, msgs []jetstream.Msg) []Outcome {
			mu.Lock()
			defer mu.Unlock()
			handled = append(handled, string(msgs[0].Data()))
			if len(handled) == 1 {
				return []Outcome{Retry(2*time.Second, errDown)}
			}
			return []Outcome{Written()}
		}
	})
	publishPayloads(t, h, "first", "second", "third")
	waitUntil(t, 10*time.Second, func() bool { return len(seen()) >= 4 }, "three messages handled and the retried one again")

	want := []string{"first", "second", "third", "first"}
	if got := seen(); !slices.Equal(got, want) {
		t.Fatalf("handled %v, want %v", got, want)
	}
}
