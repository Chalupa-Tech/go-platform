package natsconn

import (
	"bytes"
	"errors"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestConnectLogsNoCredentials(t *testing.T) {
	for name, rawURL := range map[string]string{
		"token":             "nats://s3cretvalue@nats.test:4222",
		"user and password": "nats://svcuser:s3cretvalue@nats.test:4222",
		"no scheme":         "svcuser:s3cretvalue@nats.test:4222",
	} {
		t.Run(name, func(t *testing.T) {
			ts := startTestServer(t)
			logs := &logBuffer{}
			c, err := Connect(rawURL, t.Name(), slog.New(slog.NewTextHandler(logs, nil)),
				nats.InProcessServer(ts), nats.ReconnectWait(50*time.Millisecond))
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			t.Cleanup(c.Close)
			waitUntil(t, 5*time.Second, func() bool {
				return strings.Contains(logs.String(), `msg="nats connected"`)
			}, "the connected line")

			id, err := c.GetClientID()
			if err != nil {
				t.Fatal(err)
			}
			if err := ts.current().DisconnectClientByID(id); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, 5*time.Second, func() bool {
				return strings.Contains(logs.String(), `msg="nats reconnected"`)
			}, "the reconnected line")
			c.Close()
			waitUntil(t, 5*time.Second, func() bool {
				return strings.Contains(logs.String(), `msg="nats connection closed"`)
			}, "the closed line")

			out := logs.String()
			for _, secret := range []string{"s3cretvalue", "svcuser", "@"} {
				if strings.Contains(out, secret) {
					t.Errorf("logs contain %q:\n%s", secret, out)
				}
			}
			if got := strings.Count(out, "server=nats://nats.test:4222"); got != 2 {
				t.Errorf("want the server's scheme and host on connect and reconnect, got %d:\n%s", got, out)
			}
		})
	}
}

func TestConnectErrorQuotesNoPartOfTheURL(t *testing.T) {
	for name, rawURL := range map[string]string{
		"space in password":           "nats://svcuser:s3cret value@nats.test:4222",
		"bad escape in password":      "nats://svcuser:s3cret%zzvalue@nats.test:4222",
		"slash in password":           "nats://svcuser:s3cret/value@nats.test:4222",
		"slash after digits":          "nats://svcuser:12345/value@nats.test:4222",
		"question mark in password":   "nats://svcuser:12345?value@nats.test:4222",
		"hash in password":            "nats://svcuser:12345#value@nats.test:4222",
		"slash in token":              "nats://s3cret/value@nats.test:4222",
		"second server of a list":     "nats://nats.test:4222,nats://svcuser:s3cret value@other.test:4222",
		"no scheme, space in a token": "s3cret value@nats.test:4222",
		"comma in password":           "nats://svcuser:12345,value@nats.test:4222",
		"comma in token":              "nats://s3cret,value@nats.test:4222",
		"comma, no scheme":            "svcuser:12345,value@nats.test:4222",
		"websocket, slash":            "wss://svcuser:12345/value@nats.test:443",
	} {
		t.Run(name, func(t *testing.T) {
			logs := &logBuffer{}
			c, err := Connect(rawURL, t.Name(), slog.New(slog.NewTextHandler(logs, nil)))
			if err == nil {
				c.Close()
				t.Fatal("Connect accepted a malformed URL")
			}
			if !errors.Is(err, errInvalidURL) {
				t.Errorf("err = %v, want errInvalidURL", err)
			}
			var parseErr *url.Error
			if errors.As(err, &parseErr) {
				t.Error("the parser's error is still reachable through the chain")
			}
			for _, secret := range []string{"s3cret", "value", "svcuser", "12345", "nats.test"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("error contains %q: %v", secret, err)
				}
				if strings.Contains(logs.String(), secret) {
					t.Errorf("logs contain %q: %s", secret, logs.String())
				}
			}
		})
	}
}

func TestSafeConnectError(t *testing.T) {
	// The space makes the URL invalid on purpose: the error must not quote it.
	_, parseErr := url.Parse("nats://u:s3cret value@host") //nolint:staticcheck // SA1007
	if parseErr == nil {
		t.Fatal("want a parse error")
	}
	if got := safeConnectError(parseErr); got != errInvalidURL {
		t.Errorf("safeConnectError(parse error) = %v", got)
	}
	if got := safeConnectError(nats.ErrNoServers); !errors.Is(got, nats.ErrNoServers) {
		t.Errorf("safeConnectError lost %v: %v", nats.ErrNoServers, got)
	}
}

func TestCheckURLsAccepts(t *testing.T) {
	for _, list := range [][]string{
		{nats.DefaultURL},
		{"nats://nats.nats.svc.cluster.local:4222"},
		{"nats-0:4222", "nats-1:4222"},
		{"nats://svcuser:p%40ss@nats.test:4222"},
		{"svcuser:pw@nats-0:4222", "svcuser:pw@nats-1:4222"},
		{"nats://nats-0:4222", "nats://tok@nats-1:4222"},
		{"wss://nats.test:443/ws"},
		{"wss://svcuser:pw@nats.test:443/ws/@tenant?org=@a"},
		{"wss://nats.test:443/ws/%40tenant"},
		{"nats://[::1]:4222"},
	} {
		if err := checkURLs(&nats.Options{Servers: list}); err != nil {
			t.Errorf("checkURLs(%q) = %v", list, err)
		}
	}
}

// Servers set by a caller's option are checked too.
func TestConnectChecksServersFromOptions(t *testing.T) {
	for name, opt := range map[string]nats.Option{
		"Servers": func(o *nats.Options) error {
			o.Servers = []string{"nats://svcuser:12345/value@nats.test:4222"}
			return nil
		},
		"Url": func(o *nats.Options) error {
			o.Url = "nats://svcuser:s3cret value@nats.test:4222"
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := Connect(nats.DefaultURL, t.Name(), discardLogger(), opt)
			if err == nil {
				c.Close()
				t.Fatal("Connect accepted a malformed URL")
			}
			if !errors.Is(err, errInvalidURL) {
				t.Errorf("err = %v, want errInvalidURL", err)
			}
		})
	}
}

func TestServerAddress(t *testing.T) {
	for in, want := range map[string]string{
		"":                                     "",
		"nats://tok@host:4222":                 "nats://host:4222",
		"tls://u:p@host:4222":                  "tls://host:4222",
		"wss://u:p@host:443/ws?token=s3cret#f": "wss://host:443",
		"nats://u:s3cret value@host":           "<invalid-url>",
		"nonsense":                             "<invalid-url>",
	} {
		if got := serverAddress(in); got != want {
			t.Errorf("serverAddress(%q) = %q, want %q", in, got, want)
		}
	}
}
