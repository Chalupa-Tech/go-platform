package natsconn

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// withRecorder installs a recording tracer provider and the W3C propagator
// for one test. The sampler and the span limits are set here, so that OTEL_
// variables in the environment do not change what is recorded.
func withRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		// Literal values: NewSpanLimits reads the environment.
		sdktrace.WithRawSpanLimits(sdktrace.SpanLimits{
			AttributeValueLengthLimit:   -1,
			AttributeCountLimit:         128,
			EventCountLimit:             128,
			LinkCountLimit:              128,
			AttributePerEventCountLimit: 128,
			AttributePerLinkCountLimit:  128,
		}))
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})
	return rec
}

func attrs(s sdktrace.ReadOnlySpan) map[attribute.Key]string {
	m := map[attribute.Key]string{}
	for _, kv := range s.Attributes() {
		m[kv.Key] = kv.Value.Emit()
	}
	return m
}

func TestHeaderCarrier(t *testing.T) {
	c := HeaderCarrier(nats.Header{})
	c.Set("traceparent", "a")
	c.Set("traceparent", "b")
	if got := c.Get("traceparent"); got != "b" {
		t.Fatalf("Get = %q, want b", got)
	}
	if got := c.Get("missing"); got != "" {
		t.Fatalf("Get(missing) = %q", got)
	}
	if keys := c.Keys(); len(keys) != 1 || keys[0] != "traceparent" {
		t.Fatalf("Keys = %v", keys)
	}
}

func TestPublishAndProcessShareTrace(t *testing.T) {
	rec := withRecorder(t)

	ctx, pub := StartPublish(context.Background(), "market.quote")
	msg := nats.NewMsg("market.quote.AAPL")
	Inject(ctx, msg)
	pub.End()
	if msg.Header.Get("traceparent") == "" {
		t.Fatal("Inject wrote no traceparent")
	}

	_, proc := StartProcess(context.Background(), "SCHWAB_MARKET", msg.Header)
	proc.End()

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want 2", len(spans))
	}
	p, c := spans[0], spans[1]
	if p.Name() != "publish market.quote" || p.SpanKind() != trace.SpanKindProducer {
		t.Fatalf("publish span = %q %v", p.Name(), p.SpanKind())
	}
	if c.Name() != "process SCHWAB_MARKET" || c.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("process span = %q %v", c.Name(), c.SpanKind())
	}
	if c.Parent().SpanID() != p.SpanContext().SpanID() || c.SpanContext().TraceID() != p.SpanContext().TraceID() {
		t.Fatal("process span is not a child of the publish span")
	}
	want := map[attribute.Key]string{
		"messaging.system":           "nats",
		"messaging.operation.name":   "publish",
		"messaging.destination.name": "market.quote",
	}
	got := attrs(p)
	if len(got) != len(want) {
		t.Fatalf("publish attributes = %v, want only %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("publish %s = %q, want %q", k, got[k], v)
		}
	}
	if attrs(c)["messaging.operation.name"] != "process" {
		t.Fatalf("process attributes = %v", attrs(c))
	}
}

func TestInjectCreatesHeader(t *testing.T) {
	withRecorder(t)
	ctx, span := StartPublish(context.Background(), "x")
	defer span.End()
	msg := &nats.Msg{Subject: "x"}
	Inject(ctx, msg)
	if msg.Header == nil || msg.Header.Get("traceparent") == "" {
		t.Fatal("Inject did not create a header with traceparent")
	}
}

func TestExtractWithoutHeader(t *testing.T) {
	ctx := context.Background()
	if got := Extract(ctx, nil); got != ctx {
		t.Fatal("Extract(nil) changed the context")
	}
}

// End to end through JetStream: the runner's process span continues the
// publisher's trace.
func TestRunnerContinuesPublisherTrace(t *testing.T) {
	rec := withRecorder(t)
	ts := startTestServer(t)

	seen := make(chan trace.SpanContext, 1)
	h := newHarness(t, ts, func(c *RunnerConfig) {
		c.Handler = func(ctx context.Context, msg jetstream.Msg) {
			_ = msg.Ack()
			seen <- trace.SpanContextFromContext(ctx)
		}
	})

	ctx, pub := StartPublish(context.Background(), "runner.test")
	msg := nats.NewMsg("runner.test.msg")
	msg.Data = []byte("x")
	Inject(ctx, msg)
	pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.js.PublishMsg(pctx, msg); err != nil {
		t.Fatal(err)
	}
	pub.End()

	select {
	case sc := <-seen:
		if sc.TraceID() != pub.SpanContext().TraceID() {
			t.Fatal("handler context is not in the publisher's trace")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("message not handled")
	}
	h.cancel()
	waitUntil(t, 5*time.Second, func() bool {
		for _, s := range rec.Ended() {
			if s.Name() == "process "+testStream {
				return true
			}
		}
		return false
	}, "process span ended")
}
