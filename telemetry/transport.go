package telemetry

import (
	"net"
	"net/http"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// ResponseHeaderTimeout bounds the wait for a response's headers on the
// transport Transport(nil) builds. It is a backstop for a client that sets no
// Timeout of its own: it is longer than every caller's own Timeout (the
// longest is 120 s), so for those the client's deadline still decides.
const ResponseHeaderTimeout = 3 * time.Minute

var (
	defaultBaseOnce sync.Once
	defaultBase     *http.Transport
)

// baseTransport is the transport Transport(nil) wraps: a clone of
// http.DefaultTransport taken at the first call, so it has Go's defaults and
// whatever the program set on the default before its first request (a proxy,
// a CA), and waits for response headers no longer than ResponseHeaderTimeout.
// Being its own copy, the deadline never reaches other users of the default.
func baseTransport() *http.Transport {
	defaultBaseOnce.Do(func() {
		t, ok := http.DefaultTransport.(*http.Transport) // nosemgrep: default-transport-or-client - cloned, never used as it is
		if ok {
			t = t.Clone()
		} else {
			// The default was replaced by another RoundTripper: start from
			// net/http's documented default settings.
			t = &http.Transport{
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
			}
		}
		t.ResponseHeaderTimeout = ResponseHeaderTimeout
		defaultBase = t
	})
	return defaultBase
}

// Transport wraps an http.RoundTripper to create client spans on outbound
// HTTP requests with standard OTel semantic conventions and W3C trace
// context propagation. A nil base wraps baseTransport, a copy of
// http.DefaultTransport with a response-header deadline.
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = baseTransport()
	}
	return otelhttp.NewTransport(base)
}
