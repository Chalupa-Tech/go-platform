package telemetry

import (
	"crypto/tls"
	"net/http"
	"testing"
)

// Transport(nil) wraps a copy of the process-wide default transport: the
// default's own settings, plus a response-header deadline the default lacks,
// without changing the default itself.
func TestBaseTransport_CopyOfDefaultWithHeaderDeadline(t *testing.T) {
	def := http.DefaultTransport.(*http.Transport)
	saved := def.TLSClientConfig
	def.TLSClientConfig = &tls.Config{ServerName: "set-by-main", MinVersion: tls.VersionTLS12}
	t.Cleanup(func() { def.TLSClientConfig = saved })

	base := baseTransport()
	if any(base) == any(http.DefaultTransport) {
		t.Fatal("Transport(nil) wraps http.DefaultTransport itself")
	}
	if base.ResponseHeaderTimeout != ResponseHeaderTimeout {
		t.Fatalf("ResponseHeaderTimeout = %v, want %v", base.ResponseHeaderTimeout, ResponseHeaderTimeout)
	}
	if def.ResponseHeaderTimeout != 0 {
		t.Fatalf("the default transport was changed: ResponseHeaderTimeout = %v", def.ResponseHeaderTimeout)
	}
	if base.TLSClientConfig == nil || base.TLSClientConfig.ServerName != "set-by-main" {
		t.Fatal("a setting made on the default before the first request was not kept")
	}
	if base.Proxy == nil || base.DialContext == nil || base.TLSHandshakeTimeout != def.TLSHandshakeTimeout {
		t.Fatal("the default's proxy, dial or TLS handshake settings were not kept")
	}
}
