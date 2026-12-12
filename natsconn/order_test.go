package natsconn

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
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

// countingJS counts the consumers asked of the server.
type countingJS struct {
	jetstream.JetStream
	creations int
}

func (c *countingJS) CreateOrUpdateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	c.creations++
	return c.JetStream.CreateOrUpdateConsumer(ctx, stream, cfg)
}

// open's doc comment: "recreate marks a recovery from a terminal error: it
// pauses first and is counted." So the first open neither pauses nor counts.
//
// No duration is measured. A pause is made an hour long and cut off by its
// context: whether the consumer was asked for by then says whether open asked
// before or after pausing. The first open's context only bounds the failure.
func TestOpenFirstOpenDoesNotPauseButRecoveryDoes(t *testing.T) {
	r := newOpenRunner(t)
	js := &countingJS{JetStream: r.js}
	r.js = js
	recoveries := func() float64 { return testutil.ToFloat64(r.metrics.recreation) }
	before := recoveries()
	open := func(recreate bool, step, within time.Duration) (jetstream.MessagesContext, error) {
		r.backoff = newBackoff(step, step)
		ctx, cancel := context.WithTimeout(context.Background(), within)
		defer cancel()
		iter, err := r.open(ctx, recreate)
		if iter != nil {
			iter.Stop()
		}
		return iter, err
	}

	iter, err := open(false, time.Hour, 20*time.Second)
	if err != nil || iter == nil || js.creations != 1 {
		t.Fatalf("first open: iter=%v err=%v creations=%d, want an iterator without a backoff pause", iter, err, js.creations)
	}
	if n := recoveries() - before; n != 0 {
		t.Errorf("first open counted %v recoveries, want 0", n)
	}

	iter, err = open(true, time.Hour, 100*time.Millisecond)
	if err != nil || iter != nil || js.creations != 1 {
		t.Fatalf("recovery cut off in its pause: iter=%v err=%v creations=%d, want none, no error and no consumer asked for", iter, err, js.creations-1)
	}

	iter, err = open(true, time.Millisecond, 20*time.Second)
	if err != nil || iter == nil || js.creations != 2 {
		t.Fatalf("recovery open: iter=%v err=%v creations=%d", iter, err, js.creations)
	}
	if n := recoveries() - before; n != 1 {
		t.Errorf("recovery counted %v times, want 1", n)
	}
}

// RunnerConfig.BatchHandler's doc, which ProcessBatch shares: "With more than
// one message unacked, delivery order is not handling order across failures: a
// redelivered message can arrive after later ones". Retry's doc: "a message to
// deliver again after delay".
//
// Three messages are in the stream before the runner starts, so nothing waits
// on a publisher. The first is retried after retryDelay, far longer than the
// milliseconds the other two take to be handled. The consumer's ack wait is an
// hour, so only the delayed NAK can bring the first back within the test. That
// NAK is also read off the consumer's ack subject, in the server's
// `-NAK {"delay": ns}` form.
func TestRetriedMessageIsHandledAfterLaterOnes(t *testing.T) {
	const retryDelay = 10 * time.Second
	ts := startTestServer(t)
	conn := connect(t, ts)
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	setupStream(t, js)
	publishPayloads(t, &harness{js: js}, "first", "second", "third")
	settles, err := conn.SubscribeSync("$JS.ACK." + testStream + "." + testConsumer + ".>")
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatal(err)
	}

	type delivery struct {
		payload        string
		seq, delivered uint64
	}
	var mu sync.Mutex
	var handled []delivery
	var at []time.Time
	seen := func() ([]delivery, []time.Time) {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(handled), slices.Clone(at)
	}
	newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = nil
		c.BatchSize = 1
		c.Consumer.AckWait = time.Hour
		c.ProcessBatch = func(_ context.Context, msgs []jetstream.Msg) []Outcome {
			md, err := msgs[0].Metadata()
			if err != nil {
				t.Errorf("metadata: %v", err)
				return []Outcome{Written()}
			}
			mu.Lock()
			defer mu.Unlock()
			handled = append(handled, delivery{string(msgs[0].Data()), md.Sequence.Stream, md.NumDelivered})
			at = append(at, time.Now())
			if len(handled) == 1 {
				return []Outcome{Retry(retryDelay, errDown)}
			}
			return []Outcome{Written()}
		}
	})

	// The runner's first settle is that of the message it handled first.
	nak, err := settles.NextMsg(10 * time.Second)
	if err != nil {
		t.Fatalf("no settle of the retried message: %v", err)
	}
	var opts struct {
		Delay time.Duration `json:"delay"`
	}
	body, isNak := strings.CutPrefix(string(nak.Data), "-NAK ")
	if !isNak || json.Unmarshal([]byte(body), &opts) != nil || opts.Delay != retryDelay {
		t.Fatalf("the retried message was settled with %q, want a NAK delayed by %s", nak.Data, retryDelay)
	}

	waitUntil(t, retryDelay+30*time.Second, func() bool {
		got, _ := seen()
		return len(got) >= 4
	}, "the retried message delivered again")
	got, times := seen()
	want := []delivery{{"first", 1, 1}, {"second", 2, 1}, {"third", 3, 1}, {"first", 1, 2}}
	if !slices.Equal(got, want) {
		t.Fatalf("handled (payload, sequence, delivery) %v, want %v", got, want)
	}
	// The server redelivers no earlier than the delay; a second's slack is for
	// its clock and this one's.
	if wait := times[3].Sub(times[0]); wait < retryDelay-time.Second {
		t.Fatalf("delivered again after %s, want the delay of %s first", wait, retryDelay)
	}
}
