package bao

import (
	"context"
	"errors"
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

// stallingBao is an OpenBao that accepts one login token at a time and can
// stop answering: a stalled request ends only with its context, as one on a
// real connection does.
type stallingBao struct {
	stallLogin, stallSecret atomic.Bool
	// refuse answers every secret request with 403.
	refuse atomic.Bool
}

func (s *stallingBao) RoundTrip(r *http.Request) (*http.Response, error) {
	login := strings.HasSuffix(r.URL.Path, "/login")
	if (login && s.stallLogin.Load()) || (!login && s.stallSecret.Load()) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	status, body := http.StatusOK, secretJSON
	switch {
	case login:
		body = `{"auth":{"client_token":"t"}}`
	case s.refuse.Load():
		status, body = http.StatusForbidden, `{"errors":["permission denied"]}`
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
	srv.stallSecret.Store(true)

	endsAtDeadline(t, readWith(c))
}

func TestWriteSecretContextStopsAtDeadline(t *testing.T) {
	srv := &stallingBao{}
	c := kubeClient(t, srv)
	srv.stallSecret.Store(true)

	endsAtDeadline(t, writeWith(c))
}

func TestReauthStopsAtDeadline(t *testing.T) {
	for name, call := range contextCalls {
		t.Run(name+"/login never answers", func(t *testing.T) {
			srv := &stallingBao{}
			c := kubeClient(t, srv)
			srv.refuse.Store(true)
			srv.stallLogin.Store(true)

			err := endsAtDeadline(t, call(c))
			if !strings.Contains(err.Error(), "re-auth also failed") || !strings.Contains(err.Error(), "Code: 403") {
				t.Errorf("error = %v, want both the refusal and the failed re-login", err)
			}
		})

		t.Run(name+"/another re-login is running", func(t *testing.T) {
			srv := &stallingBao{}
			c := kubeClient(t, srv)
			srv.refuse.Store(true)
			c.loginTurn <- struct{}{} // another caller's login, never finishing

			endsAtDeadline(t, call(c))
		})

		t.Run(name+"/retry never answers", func(t *testing.T) {
			srv := &stallingBao{}
			c := kubeClient(t, srv)
			attempts := 0

			endsAtDeadline(t, func(ctx context.Context) error {
				return c.withReauth(ctx, "test", func() error {
					attempts++
					srv.refuse.Store(attempts == 1)
					srv.stallSecret.Store(attempts > 1)
					return call(c)(ctx)
				})
			})
			if attempts != 2 {
				t.Errorf("attempts = %d, want the refused one and the retry", attempts)
			}
		})
	}
}

// A re-login cut short by its deadline must free the turn for the next caller.
func TestReauthAfterAnAbandonedLogin(t *testing.T) {
	srv := &stallingBao{}
	c := kubeClient(t, srv)
	srv.refuse.Store(true)
	srv.stallLogin.Store(true)
	endsAtDeadline(t, readWith(c))

	srv.stallLogin.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), returnWithin)
	defer cancel()
	_, err := c.ReadSecretContext(ctx, "secret/data/app")
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the server's refusal", err)
	}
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

	// The client does not keep ctx: it works once the server answers.
	srv.stallLogin.Store(false)
	if _, err := c.ReadSecret("secret/data/app"); err != nil {
		t.Fatalf("ReadSecret after NewContext's deadline: %v", err)
	}
}
