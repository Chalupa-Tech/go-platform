package telemetry

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Middleware returns an HTTP middleware that creates server spans for each
// request with standard OTel HTTP semantic conventions.
func Middleware(next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, "")
}
