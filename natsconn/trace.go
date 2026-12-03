package natsconn

import (
	"context"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// No OpenTelemetry instrumentation for the nats.go client exists in
// opentelemetry-go-contrib (checked 2026-12-03), so the carrier and spans are
// written here.

const tracerName = "github.com/Chalupa-Tech/go-platform/natsconn"

// HeaderCarrier adapts nats.Header to OpenTelemetry's TextMapCarrier, so a
// propagator can write trace context into a message and read it back.
// Keys are used as given: the W3C propagator writes lower-case traceparent
// and tracestate, and reads the same.
type HeaderCarrier nats.Header

var _ propagation.TextMapCarrier = HeaderCarrier(nil)

// Get returns the first value for key.
func (c HeaderCarrier) Get(key string) string {
	if v := c[key]; len(v) > 0 {
		return v[0]
	}
	return ""
}

// Set replaces the values for key.
func (c HeaderCarrier) Set(key, value string) { c[key] = []string{value} }

// Keys lists the header keys.
func (c HeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

// Inject writes the trace context in ctx into msg's headers with the global
// propagator, creating the header map if msg has none.
func Inject(ctx context.Context, msg *nats.Msg) {
	if msg.Header == nil {
		msg.Header = nats.Header{}
	}
	otel.GetTextMapPropagator().Inject(ctx, HeaderCarrier(msg.Header))
}

// Extract returns ctx with the trace context read from h.
// A nil or empty header returns ctx unchanged.
func Extract(ctx context.Context, h nats.Header) context.Context {
	if len(h) == 0 {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, HeaderCarrier(h))
}

// StartPublish starts a producer span named "publish <destination>".
// Inject its context into the message before publishing it:
//
//	ctx, span := natsconn.StartPublish(ctx, streams.SubjectQuote)
//	defer span.End()
//	msg := nats.NewMsg(streams.QuoteSubject(sym))
//	natsconn.Inject(ctx, msg)
//
// destination should be low-cardinality: the subject without a per-symbol
// token. The messaging conventions are not stable, so the span carries only
// the system, operation and destination attributes.
func StartPublish(ctx context.Context, destination string) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(ctx, "publish "+destination,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(spanAttrs("publish", destination)...),
	)
}

// StartProcess starts a consumer span named "process <destination>" whose
// parent is the trace context carried in h, if any.
func StartProcess(ctx context.Context, destination string, h nats.Header) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(Extract(ctx, h), "process "+destination,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(spanAttrs("process", destination)...),
	)
}

func spanAttrs(operation, destination string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("messaging.system", "nats"),
		attribute.String("messaging.operation.name", operation),
		attribute.String("messaging.destination.name", destination),
	}
}
