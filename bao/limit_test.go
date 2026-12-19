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
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

// documentedLimit is the CHANGELOG's "8 MiB", written out here so that a
// change of the constant fails these tests.
const documentedLimit = 8 << 20

// sizedBody is json padded with spaces to n bytes, so the whole body decodes
// and only its length can refuse it. The spaces follow the json, so a body cut
// short still decodes, unless jsonLast puts them first and the json's last
// byte is the body's. eofWithData returns io.EOF with the final bytes, as an
// io.Reader may, instead of on the next call. read counts the bytes taken.
type sizedBody struct {
	json                  string
	n, read               int
	jsonLast, eofWithData bool
}

func (b *sizedBody) Read(p []byte) (int, error) {
	if b.read >= b.n {
		return 0, io.EOF
	}
	p = p[:min(len(p), b.n-b.read)]
	start := 0
	if b.jsonLast {
		start = b.n - len(b.json)
	}
	for i := range p {
		p[i] = ' '
		if at := b.read + i - start; at >= 0 && at < len(b.json) {
			p[i] = b.json[at]
		}
	}
	b.read += len(p)
	if b.eofWithData && b.read == b.n {
		return len(p), io.EOF
	}
	return len(p), nil
}

func (b *sizedBody) Close() error { return nil }

// oneResponse answers every request with status and body.
type oneResponse struct {
	status int
	body   *sizedBody
}

func (o oneResponse) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: o.status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       o.body,
		Request:    r,
	}, nil
}

const secretJSON = `{"data":{"data":{"key":"value"}}}`

func sizedClient(t *testing.T, rt http.RoundTripper) *Client {
	t.Helper()
	cleanBaoEnv(t)
	c, err := New(Config{Address: "http://openbao.test", Token: "test-token", transport: rt, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// short keeps a failure message readable: an uncapped error response carries
// the whole body in its error.
func short(err error) string {
	if err == nil {
		return "<nil>"
	}
	s := err.Error()
	return s[:min(len(s), 300)]
}

// CHANGELOG: a response body of 8 MiB is read, all of it: its last byte closes
// the JSON.
func TestResponseBodyAtTheLimitIsRead(t *testing.T) {
	for name, eofWithData := range map[string]bool{"EOF after the data": false, "EOF with the data": true} {
		t.Run(name, func(t *testing.T) {
			body := &sizedBody{json: secretJSON, n: documentedLimit, jsonLast: true, eofWithData: eofWithData}
			data, err := sizedClient(t, oneResponse{http.StatusOK, body}).ReadSecret("secret/data/app")
			if err != nil {
				t.Fatalf("ReadSecret of a body at the limit: %s", short(err))
			}
			if data["key"] != "value" || body.read != documentedLimit {
				t.Fatalf("data = %v after %d bytes", data, body.read)
			}
		})
	}
}

// CHANGELOG: a body over 8 MiB is refused with an error naming the limit and
// the status, on every response bao reads, and no more than the limit and the
// one byte that shows it is longer is taken from it.
func TestResponseBodyOverTheLimitIsRefused(t *testing.T) {
	jwt := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(jwt, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		status int
		json   string
		call   func(*Client) error
	}{
		"read": {http.StatusOK, secretJSON, func(c *Client) error {
			_, err := c.ReadSecret("secret/data/app")
			return err
		}},
		"write": {http.StatusOK, `{"data":{"version":1}}`, func(c *Client) error {
			return c.WriteSecret("secret/data/app", map[string]interface{}{"key": "value"})
		}},
		"error response": {http.StatusBadRequest, `{"errors":["bad request"]}`, func(c *Client) error {
			_, err := c.ReadSecret("secret/data/app")
			return err
		}},
		// The library reads a 404's body again after the first error. A body
		// that then ended cleanly would make this a missing secret.
		"404 response": {http.StatusNotFound, `{"errors":[]}`, func(c *Client) error {
			_, err := c.ReadSecret("secret/data/app")
			return err
		}},
		// The login goes out on its own client; New only logs its failure.
		"login": {http.StatusOK, `{"auth":{"client_token":"t"}}`, func(c *Client) error {
			c.tokenPath = jwt
			return c.authenticate(context.Background())
		}},
	} {
		t.Run(name, func(t *testing.T) {
			want := fmt.Sprintf("response body is over the 8388608 byte limit (HTTP status %d)", tc.status)
			for _, over := range []struct {
				n           int
				eofWithData bool
			}{
				{documentedLimit + 1, false},
				{documentedLimit + 1, true},
				{2 * documentedLimit, false},
			} {
				body := &sizedBody{json: tc.json, n: over.n, eofWithData: over.eofWithData}
				err := tc.call(sizedClient(t, oneResponse{tc.status, body}))
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("%d bytes (EOF with data %v): error = %s, want %q", over.n, over.eofWithData, short(err), want)
				}
				if body.read > documentedLimit+1 {
					t.Errorf("%d bytes: read %d of the body, want at most %d", over.n, body.read, documentedLimit+1)
				}
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Client's doc: "When using K8s auth, it automatically re-authenticates on 403
// errors." A 403 stays one when its body is over the limit; another status
// over the limit is not one. The library logs in again after any 403, so the
// bytes taken from the refused body show that the limit applied to it.
func TestOversizedForbiddenResponseLogsInAgain(t *testing.T) {
	cleanBaoEnv(t)
	jwt := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(jwt, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		status int
		tokens []string // the token of each read
	}{
		"403": {http.StatusForbidden, []string{"token-1", "token-2"}},
		"400": {http.StatusBadRequest, []string{"token-1"}},
	} {
		t.Run(name, func(t *testing.T) {
			logins := 0
			var tokens []string
			mux := http.NewServeMux()
			mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
				logins++
				_, _ = fmt.Fprintf(w, `{"auth":{"client_token":"token-%d"}}`, logins)
			})
			mux.HandleFunc("/v1/secret/data/app", func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, secretJSON)
			})
			srv := newFakeServer(mux)
			// The first token's read is refused with a body twice the limit.
			refused := &sizedBody{json: `{"errors":["refused"]}`, n: 2 * documentedLimit}
			rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/v1/secret/data/app" {
					token := r.Header.Get("X-Vault-Token")
					tokens = append(tokens, token)
					if token == "token-1" {
						return oneResponse{tc.status, refused}.RoundTrip(r)
					}
				}
				return srv.RoundTrip(r)
			})
			c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: jwt, transport: rt, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			data, err := c.ReadSecret("secret/data/app")
			if tc.status == http.StatusForbidden && (err != nil || data["key"] != "value") {
				t.Fatalf("ReadSecret = %v, %s; want the secret after a re-login", data, short(err))
			}
			if tc.status != http.StatusForbidden && err == nil {
				t.Fatal("an oversized error response was not returned")
			}
			if refused.read != documentedLimit+1 {
				t.Errorf("took %d bytes of the refused body, want %d", refused.read, documentedLimit+1)
			}
			if logins != len(tc.tokens) || !slices.Equal(tokens, tc.tokens) {
				t.Fatalf("logins = %d, reads with %v; want %d logins and reads with %v", logins, tokens, len(tc.tokens), tc.tokens)
			}
		})
	}
}

// The same doc for a 403 whose body breaks off before it ends: it is still a
// 403, so the client logs in again. A broken body with another status is not.
func TestTruncatedForbiddenResponseLogsInAgain(t *testing.T) {
	cleanBaoEnv(t)
	jwt := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(jwt, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		status, logins int
	}{
		"403": {http.StatusForbidden, 2},
		"400": {http.StatusBadRequest, 1},
		// The read after the re-login breaks too: the caller gets the cause.
		"403 twice": {http.StatusForbidden, 2},
	} {
		t.Run(name, func(t *testing.T) {
			logins := 0
			mux := http.NewServeMux()
			mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
				logins++
				_, _ = fmt.Fprintf(w, `{"auth":{"client_token":"token-%d"}}`, logins)
			})
			mux.HandleFunc("/v1/secret/data/app", func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, secretJSON)
			})
			srv := newFakeServer(mux)
			rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/v1/secret/data/app" && (name == "403 twice" || r.Header.Get("X-Vault-Token") == "token-1") {
					body := io.MultiReader(strings.NewReader(`{"errors":["ref`), iotest.ErrReader(io.ErrUnexpectedEOF))
					return &http.Response{StatusCode: tc.status, Header: http.Header{}, Body: io.NopCloser(body), Request: r}, nil
				}
				return srv.RoundTrip(r)
			})
			c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: jwt, transport: rt, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			data, err := c.ReadSecret("secret/data/app")
			if name == "403" && (err != nil || data["key"] != "value") {
				t.Fatalf("ReadSecret = %v, %v; want the secret after a re-login", data, err)
			}
			if name != "403" && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("err = %v, want the read error", err)
			}
			if logins != tc.logins {
				t.Fatalf("logins = %d, want %d", logins, tc.logins)
			}
		})
	}
}
