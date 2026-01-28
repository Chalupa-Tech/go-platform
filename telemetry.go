package telemetry

import (
	"log/slog"
	"os"
)

// Init sets up the global logger.
// Currently it configures slog to use JSON handler.
// Future improvements will add OpenTelemetry hooks.
func Init(serviceName, version string) (shutdown func(), err error) {
	// Configure slog to use JSON handler
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// Set default attributes
	logger = logger.With(
		slog.String("service", serviceName),
		slog.String("version", version),
	)

	// Set as global default
	slog.SetDefault(logger)

	// Return a no-op shutdown for now
	shutdown = func() {
		// Cleanup logic for OTel will go here
	}
	return shutdown, nil
}
