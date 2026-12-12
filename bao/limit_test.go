package bao

import (
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// documentedLimit is the CHANGELOG's "8 MiB", written out here so that a
// change of the constant fails these tests.
const documentedLimit = 8 << 20

// sizedBody is json followed by spaces up to n bytes, so the whole body
// decodes and only its length can refuse it. read counts the bytes taken.
type sizedBody struct {
	json    string
	n, read int
}

func (b *sizedBody) Read(p []byte) (int, error) {
	if b.read >= b.n {
		return 0, io.EOF
	}
	p = p[:min(len(p), b.n-b.read)]
	for i := range p {
		p[i] = ' '
		if at := b.read + i; at < len(b.json) {
			p[i] = b.json[at]
		}
	}
	b.read += len(p)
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

// CHANGELOG: a response body of 8 MiB is read.
func TestResponseBodyAtTheLimitIsRead(t *testing.T) {
	body := &sizedBody{json: secretJSON, n: documentedLimit}
	data, err := sizedClient(t, oneResponse{http.StatusOK, body}).ReadSecret("secret/data/app")
	if err != nil {
		t.Fatalf("ReadSecret of a body at the limit: %s", short(err))
	}
	if data["key"] != "value" || body.read != documentedLimit {
		t.Fatalf("data = %v after %d bytes", data, body.read)
	}
}

// CHANGELOG: a body over 8 MiB is refused with an error naming the limit, on
// every response bao reads, and no more than the limit and the one byte that
// shows it is longer is taken from it.
func TestResponseBodyOverTheLimitIsRefused(t *testing.T) {
	const want = "response body is over the 8388608 byte limit"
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
		// The login goes out on its own client; New only logs its failure.
		"login": {http.StatusOK, `{"auth":{"client_token":"t"}}`, func(c *Client) error {
			c.tokenPath = jwt
			return c.authenticate()
		}},
	} {
		t.Run(name, func(t *testing.T) {
			body := &sizedBody{json: tc.json, n: documentedLimit + 1}
			err := tc.call(sizedClient(t, oneResponse{tc.status, body}))
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("error = %s, want %q", short(err), want)
			}

			body = &sizedBody{json: tc.json, n: 2 * documentedLimit}
			_ = tc.call(sizedClient(t, oneResponse{tc.status, body}))
			if body.read > documentedLimit+1 {
				t.Fatalf("read %d bytes of the body, want at most %d", body.read, documentedLimit+1)
			}
		})
	}
}
