package bao

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	// testDeadline is the context's time in these tests, and returnWithin is
	// how long a call gets to notice it. Both are far under the OpenBao
	// library's own 60 s request timeout.
	testDeadline = 50 * time.Millisecond
	returnWithin = 5 * time.Second
)

// stallingBao is an OpenBao that issues a new token at each login, refuses
// requests without the latest one, and can stop answering: a stalled request
// ends only with its context, as one on a real connection does.
type stallingBao struct {
	stallLogin atomic.Bool
	// refuseFirst secret requests get 403 whatever their token.
	refuseFirst atomic.Int64
	// stallAfter, when set, stalls every secret request after that many.
	stallAfter atomic.Int64
	// stallSecrets stalls every secret request.
	stallSecrets    atomic.Bool
	logins, secrets atomic.Int64
	// loginStalled is sent to when a login stalls, if it is set.
	loginStalled chan struct{}
}

func (s *stallingBao) RoundTrip(r *http.Request) (*http.Response, error) {
	status, body := http.StatusOK, secretJSON
	if strings.HasSuffix(r.URL.Path, "/login") {
		n := s.logins.Add(1)
		if s.stallLogin.Load() {
			if s.loginStalled != nil {
				s.loginStalled <- struct{}{}
			}
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		body = fmt.Sprintf(`{"auth":{"client_token":"t%d"}}`, n)
	} else {
		n := s.secrets.Add(1)
		if after := s.stallAfter.Load(); s.stallSecrets.Load() || (after > 0 && n > after) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		if n <= s.refuseFirst.Load() || !strings.HasPrefix(r.Header.Get("X-Vault-Token"), "t") {
			status, body = http.StatusForbidden, `{"errors":["permission denied"]}`
		}
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    r,
	}, nil
}

func kubeConfig(t *testing.T, rt http.RoundTripper) Config {
	t.Helper()
	cleanBaoEnv(t)
	jwt := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(jwt, []byte("jwt"), 0o600); err != nil {
		t.Fatalf("writing token file: %v", err)
	}
	return Config{
		Address:   "http://openbao.test",
		KubeRole:  "app-role",
		TokenPath: jwt,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		transport: rt,
	}
}

func kubeClient(t *testing.T, rt http.RoundTripper) *Client {
	t.Helper()
	c, err := New(kubeConfig(t, rt))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// endsAtDeadline runs call under testDeadline and fails unless it returns
// promptly with the deadline's error.
func endsAtDeadline(t *testing.T, call func(context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testDeadline)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- call(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want one wrapping context.DeadlineExceeded", err)
		}
		return err
	case <-time.After(returnWithin):
		t.Fatalf("still running %s after a %s deadline", returnWithin, testDeadline)
		return nil
	}
}

func readWith(c *Client) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := c.ReadSecretContext(ctx, "secret/data/app")
		return err
	}
}

func writeWith(c *Client) func(context.Context) error {
	return func(ctx context.Context) error {
		return c.WriteSecretContext(ctx, "secret/data/app", map[string]interface{}{"k": "v"})
	}
}

var contextCalls = map[string]func(*Client) func(context.Context) error{
	"read":  readWith,
	"write": writeWith,
}

func TestReadSecretContextStopsAtDeadline(t *testing.T) {
	srv := &stallingBao{}
	c := kubeClient(t, srv)
	srv.stallSecrets.Store(true)

	_ = endsAtDeadline(t, readWith(c))
}

func TestWriteSecretContextStopsAtDeadline(t *testing.T) {
	srv := &stallingBao{}
	c := kubeClient(t, srv)
	srv.stallSecrets.Store(true)

	_ = endsAtDeadline(t, writeWith(c))
}

// requests fails unless srv has seen that many logins and secret requests.
func requests(t *testing.T, srv *stallingBao, logins, secrets int64) {
	t.Helper()
	if l, s := srv.logins.Load(), srv.secrets.Load(); l != logins || s != secrets {
		t.Errorf("requests: %d logins and %d secret requests, want %d and %d", l, s, logins, secrets)
	}
}

// Each case is one call of a public method, refused and then stopped at a
// different step of the re-login and retry.
func TestReauthStopsAtDeadline(t *testing.T) {
	for name, call := range contextCalls {
		t.Run(name+"/login never answers", func(t *testing.T) {
			srv := &stallingBao{}
			c := kubeClient(t, srv)
			srv.refuseFirst.Store(1)
			srv.stallLogin.Store(true)

			err := endsAtDeadline(t, call(c))
			if !strings.Contains(err.Error(), "re-auth also failed") || !strings.Contains(err.Error(), "Code: 403") {
				t.Errorf("error = %v, want both the refusal and the failed re-login", err)
			}
			requests(t, srv, 2, 1)
		})

		t.Run(name+"/retry never answers", func(t *testing.T) {
			srv := &stallingBao{}
			c := kubeClient(t, srv)
			srv.refuseFirst.Store(1)
			srv.stallAfter.Store(1)

			_ = endsAtDeadline(t, call(c))
			requests(t, srv, 2, 2)
		})

		// One caller's login is under way; another, refused with the same token,
		// gives up at its own deadline and leaves the turn with the first.
		t.Run(name+"/another re-login is running", func(t *testing.T) {
			srv := &stallingBao{loginStalled: make(chan struct{}, 1)}
			c := kubeClient(t, srv)
			srv.refuseFirst.Store(2)
			srv.stallLogin.Store(true)

			ownerCtx, cancelOwner := context.WithCancel(context.Background())
			defer cancelOwner()
			owner := make(chan error, 1)
			go func() { owner <- call(c)(ownerCtx) }()
			<-srv.loginStalled

			_ = endsAtDeadline(t, call(c))
			requests(t, srv, 2, 2)
			if len(c.loginTurn) != 1 {
				t.Error("the waiter released the login turn of the caller logging in")
			}

			cancelOwner()
			if err := <-owner; !errors.Is(err, context.Canceled) {
				t.Errorf("owner's error = %v, want one wrapping context.Canceled", err)
			}
			if len(c.loginTurn) != 0 {
				t.Error("the login turn is still held after its owner returned")
			}
		})
	}
}

// A re-login cut short by its deadline must leave the next caller able to log in.
func TestReauthAfterAnAbandonedLogin(t *testing.T) {
	srv := &stallingBao{}
	c := kubeClient(t, srv)
	srv.refuseFirst.Store(2)
	srv.stallLogin.Store(true)
	_ = endsAtDeadline(t, readWith(c))

	srv.stallLogin.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), returnWithin)
	defer cancel()
	if _, err := c.ReadSecretContext(ctx, "secret/data/app"); err != nil {
		t.Fatalf("ReadSecretContext after an abandoned login: %v", err)
	}
	requests(t, srv, 3, 3)
}

func TestNewContextStopsAtDeadline(t *testing.T) {
	srv := &stallingBao{}
	srv.stallLogin.Store(true)
	cfg := kubeConfig(t, srv)

	ctx, cancel := context.WithTimeout(context.Background(), testDeadline)
	defer cancel()
	start := time.Now()
	c, err := NewContext(ctx, cfg)
	if err != nil || c == nil {
		t.Fatalf("NewContext = %v, %v; a failed initial login is not fatal", c, err)
	}
	if took := time.Since(start); took > returnWithin {
		t.Fatalf("NewContext took %s under a %s deadline", took, testDeadline)
	}
	requests(t, srv, 1, 0)

	// The client does not keep ctx: its first read is refused, having no token,
	// and logs in.
	srv.stallLogin.Store(false)
	if _, err := c.ReadSecret("secret/data/app"); err != nil {
		t.Fatalf("ReadSecret after NewContext's deadline: %v", err)
	}
	requests(t, srv, 2, 2)
}

// halfBody answers 404 with a body that stops until the request's context ends,
// then fails as a closed connection does.
type halfBody struct {
	ctx  context.Context
	read bool
}

func (b *halfBody) Read([]byte) (int, error) {
	<-b.ctx.Done()
	if !b.read {
		b.read = true
		return 0, b.ctx.Err()
	}
	return 0, errors.New("http: read on closed response body")
}

func (b *halfBody) Close() error { return nil }

type stalled404 struct{}

func (stalled404) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: &halfBody{ctx: r.Context()}, Request: r}, nil
}

// The library reads a 404's body twice and returns the second error, which
// does not say that the context ended.
func TestContextErrorSurvivesAStalled404(t *testing.T) {
	for name, call := range contextCalls {
		t.Run(name, func(t *testing.T) {
			cleanBaoEnv(t)
			c, err := New(Config{Address: "http://openbao.test", Token: "t", transport: stalled404{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			_ = endsAtDeadline(t, call(c))
		})
	}
}
