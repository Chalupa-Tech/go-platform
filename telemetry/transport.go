package telemetry

import (
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// ResponseHeaderTimeout bounds the wait for a response's headers on the
// transport Transport(nil) builds. It is a backstop for a client that sets no
// Timeout of its own: it is longer than every caller's own Timeout (the
// longest is 120 s), so for those the client's deadline still decides.
const ResponseHeaderTimeout = 3 * time.Minute

// defaultBase is the transport Transport(nil) wraps. It has the settings of
// net/http's default transport, but is this package's own, so nothing
// another package sets on http.DefaultTransport reaches it, and it waits for
// response headers no longer than ResponseHeaderTimeout.
var defaultBase = newBaseTransport()

func newBaseTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: ResponseHeaderTimeout,
	}
}

// Transport wraps an http.RoundTripper to create client spans on outbound
// HTTP requests with standard OTel semantic conventions and W3C trace
// context propagation. A nil base wraps this package's own transport,
// never http.DefaultTransport.
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = defaultBase
	}
	return otelhttp.NewTransport(base)
}
