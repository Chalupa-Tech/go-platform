package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
)

// InitOption configures Init.
type InitOption func(*initConfig)

type initConfig struct {
	level slog.Leveler
}

// WithLogLevel sets the lowest level the global logger writes (default Info).
// Pass a *slog.LevelVar to change the level while the service runs.
func WithLogLevel(level slog.Leveler) InitOption {
	return func(c *initConfig) { c.level = level }
}

// Init sets up the global logger and OpenTelemetry tracer.
// It configures slog to use JSON handler and OTel to export traces via OTLP/gRPC.
func Init(ctx context.Context, serviceName, version string, opts ...InitOption) (shutdown func(), err error) {
	var cfg initConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	// 1. Configure slog (structured logging with trace context injection)
	jsonHandler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.level})
	traceAwareHandler := newTraceHandler(jsonHandler)
	logger := slog.New(traceAwareHandler)
	logger = logger.With(
		slog.String("service", serviceName),
		slog.String("version", version),
	)
	slog.SetDefault(logger)

	// 2. Configure OpenTelemetry Resource
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
			semconv.ServiceVersion(version),
		),
		resource.WithHost(), // Adds hostname, etc.
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource: %w", err)
	}

	// 3. Configure OTLP Exporter (gRPC)
	// Expects OTEL_EXPORTER_OTLP_ENDPOINT to be set, or defaults to localhost:4317
	traceExporter, err := otlptracegrpc.New(ctx)

	if err != nil {
		// Log warning but don't fail app start if observability backend is down?
		// For now, fail fast as per "robustness".
		// Actually, in many cases, we might want to continue without tracing if the collector is down,
		// but OTLP exporter usually tries to connect in background unless WithInsecure/etc is messed up.
		// However, New() might not connect immediately.
		return nil, fmt.Errorf("failed to create trace exporter: %w", err)
	}

	// 4. Configure TracerProvider
	bsp := sdktrace.NewBatchSpanProcessor(traceExporter)
	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithResource(res),
		sdktrace.WithSpanProcessor(bsp),
	)

	// 5. Set Global TracerProvider
	otel.SetTracerProvider(tracerProvider)

	// 6. Set Global Propagator (W3C TraceContext + Baggage)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	// 7. Set Global Error Handler
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		slog.Error("OpenTelemetry error", "error", err)
	}))

	// 7. Return Shutdown function
	shutdown = func() {
		// Flush logging if necessary (slog doesn't need explicit flush usually)

		// Shutdown OTel
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second) // Oops, time pkg needed
		defer cancel()
		if err := tracerProvider.Shutdown(shutdownCtx); err != nil {
			slog.Error("Failed to shutdown TracerProvider", "error", err)
		}
	}

	return shutdown, nil
}
