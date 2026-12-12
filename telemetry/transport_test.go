package telemetry

import (
	"net/http"
	"testing"
)

// Transport(nil) must not wrap the process-wide default transport, which has
// no response-header deadline and which any package can change.
func TestDefaultBase_OwnTransportWithHeaderDeadline(t *testing.T) {
	if any(defaultBase) == any(http.DefaultTransport) {
		t.Fatal("Transport(nil) wraps http.DefaultTransport")
	}
	if defaultBase.ResponseHeaderTimeout <= 0 {
		t.Fatalf("ResponseHeaderTimeout = %v, want a deadline", defaultBase.ResponseHeaderTimeout)
	}
	if defaultBase.DialContext == nil || defaultBase.TLSHandshakeTimeout <= 0 {
		t.Fatal("dial and TLS handshake are not bounded")
	}
	if defaultBase.Proxy == nil {
		t.Fatal("the proxy from the environment is not honoured")
	}
}
