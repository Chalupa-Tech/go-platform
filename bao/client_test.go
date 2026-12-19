package bao

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// fakeServer serves an http.Handler in memory through the client's transport,
// so the tests need no listening port.
type fakeServer struct {
	URL string
	h   http.Handler
}

func newFakeServer(h http.Handler) *fakeServer {
	return &fakeServer{URL: "http://openbao.test", h: h}
}

func (f *fakeServer) Close() {}

func (f *fakeServer) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, r)
	resp := rec.Result()
	resp.Request = r
	return resp, nil
}

// newTestServer creates an httptest server that simulates OpenBao KV v2 endpoints.
func newTestServer(t *testing.T, secrets map[string]map[string]interface{}) *fakeServer {
	t.Helper()
	mux := http.NewServeMux()

	// KV v2 read handler
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path[len("/v1/"):]

		switch r.Method {
		case http.MethodGet:
			data, ok := secrets[path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"errors": []string{"no secret at path"},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"data": map[string]interface{}{
					"data":     data,
					"metadata": map[string]interface{}{"version": 1},
				},
			})

		case http.MethodPost, http.MethodPut:
			var body struct {
				Data map[string]interface{} `json:"data"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			secrets[path] = body.Data
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"data": map[string]interface{}{
					"version": 1,
				},
			})

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	return newFakeServer(mux)
}

func newTestClient(t *testing.T, srv *fakeServer) *Client {
	t.Helper()
	cleanBaoEnv(t)
	c, err := New(Config{
		Address:   srv.URL,
		Token:     "test-token",
		transport: srv,
		Logger:    slog.Default(),
	})
	if err != nil {
		t.Fatalf("creating test client: %v", err)
	}
	return c
}

func TestReadSecret(t *testing.T) {
	secrets := map[string]map[string]interface{}{
		"secret/data/app/schwab": {
			"api_key":    "test-client-id",
			"api_secret": "test-client-secret",
		},
	}
	srv := newTestServer(t, secrets)
	defer srv.Close()

	c := newTestClient(t, srv)

	data, err := c.ReadSecret("secret/data/app/schwab")
	if err != nil {
		t.Fatalf("ReadSecret: %v", err)
	}

	if data["api_key"] != "test-client-id" {
		t.Errorf("expected api_key=test-client-id, got %v", data["api_key"])
	}
	if data["api_secret"] != "test-client-secret" {
		t.Errorf("expected api_secret=test-client-secret, got %v", data["api_secret"])
	}
}

func TestReadSecretNotFound(t *testing.T) {
	srv := newTestServer(t, map[string]map[string]interface{}{})
	defer srv.Close()

	c := newTestClient(t, srv)

	_, err := c.ReadSecret("secret/data/nonexistent")
	if err == nil {
		t.Fatal("expected error for missing secret")
	}
}

func TestWriteSecret(t *testing.T) {
	secrets := make(map[string]map[string]interface{})
	srv := newTestServer(t, secrets)
	defer srv.Close()

	c := newTestClient(t, srv)

	data := map[string]interface{}{
		"refresh_token": "rt-123",
		"access_token":  "at-456",
		"issued_at":     "2026-03-23T16:00:00Z",
		"expires_at":    "2026-03-30T16:00:00Z",
		"registration":  "individual",
	}

	if err := c.WriteSecret("secret/data/app/tokens/individual", data); err != nil {
		t.Fatalf("WriteSecret: %v", err)
	}

	// Verify the data was stored.
	stored, ok := secrets["secret/data/app/tokens/individual"]
	if !ok {
		t.Fatal("secret not found in store after write")
	}
	if stored["refresh_token"] != "rt-123" {
		t.Errorf("expected refresh_token=rt-123, got %v", stored["refresh_token"])
	}
}

func TestWriteThenRead(t *testing.T) {
	secrets := make(map[string]map[string]interface{})
	srv := newTestServer(t, secrets)
	defer srv.Close()

	c := newTestClient(t, srv)

	path := "secret/data/app/tokens/individual"
	writeData := map[string]interface{}{
		"refresh_token": "rt-round-trip",
		"access_token":  "at-round-trip",
		"registration":  "individual",
	}

	if err := c.WriteSecret(path, writeData); err != nil {
		t.Fatalf("WriteSecret: %v", err)
	}

	readData, err := c.ReadSecret(path)
	if err != nil {
		t.Fatalf("ReadSecret after write: %v", err)
	}

	if readData["refresh_token"] != "rt-round-trip" {
		t.Errorf("expected refresh_token=rt-round-trip, got %v", readData["refresh_token"])
	}
}

func TestReadSecret_ReauthOn403(t *testing.T) {
	// Simulate a vault that returns 403 on the first read, then succeeds after re-auth.
	// We use a token-based client and manually trigger the 403 path via withReauth.
	callCount := 0
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount == 1 {
			// First call: 403 (expired token).
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"errors": []string{"permission denied"},
			})
			return
		}
		// Subsequent calls: success.
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"data": map[string]interface{}{
				"data":     map[string]interface{}{"key": "value"},
				"metadata": map[string]interface{}{"version": 1},
			},
		})
	})
	srv := newFakeServer(mux)
	defer srv.Close()

	c := newTestClient(t, srv)
	// Simulate K8s auth by setting kubeRole — but since we can't actually
	// do K8s auth in a test, test withReauth directly.
	var result map[string]interface{}
	err := c.withReauth(context.Background(), "test-read", func() error {
		secret, readErr := c.client.Logical().Read("secret/data/test")
		if readErr != nil {
			return readErr
		}
		if secret != nil && secret.Data != nil {
			if d, ok := secret.Data["data"].(map[string]interface{}); ok {
				result = d
			}
		}
		return nil
	})

	// Without kubeRole set, withReauth should NOT retry (returns original 403 error).
	if err == nil {
		t.Fatal("expected 403 error when kubeRole is empty (no re-auth possible)")
	}
	if callCount != 1 {
		t.Errorf("expected 1 call (no retry without kubeRole), got %d", callCount)
	}
	_ = result
}

func TestIs403(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"generic error", fmt.Errorf("something broke"), false},
		{"403 in string", fmt.Errorf("vault: Code: 403. permission denied"), true},
		{"404 in string", fmt.Errorf("vault: Code: 404. not found"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := is403(tt.err); got != tt.want {
				t.Errorf("is403(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestNewClientNoAuth(t *testing.T) {
	// VAULT_TOKEN is unset among the rest.
	cleanBaoEnv(t)

	_, err := New(Config{
		Address: "http://localhost:8200",
		Logger:  slog.Default(),
	})
	if err == nil {
		t.Fatal("expected error when no auth method configured")
	}
}

// With Kubernetes auth, a 403 triggers one login and one retry.
func TestReadSecret_ReloginOn403WithKubeAuth(t *testing.T) {
	cleanBaoEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}

	var logins, reads int
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
		logins++
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["role"] != "app-role" || body["jwt"] != "sa-jwt" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"auth": map[string]interface{}{"client_token": fmt.Sprintf("token-%d", logins)},
		})
	})
	mux.HandleFunc("/v1/secret/data/app/config", func(w http.ResponseWriter, r *http.Request) {
		reads++
		// The token from the first login has expired; the second is good.
		if r.Header.Get("X-Vault-Token") != "token-2" {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"errors": []string{"permission denied"}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"data": map[string]interface{}{"data": map[string]interface{}{"key": "value"}},
		})
	})
	srv := newFakeServer(mux)
	defer srv.Close()

	c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: tokenFile, Logger: slog.Default(), transport: srv})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if logins != 1 {
		t.Fatalf("logins after New = %d, want 1", logins)
	}

	data, err := c.ReadSecret("secret/data/app/config")
	if err != nil {
		t.Fatalf("ReadSecret: %v", err)
	}
	if data["key"] != "value" {
		t.Fatalf("data = %v", data)
	}
	if logins != 2 || reads != 2 {
		t.Fatalf("logins=%d reads=%d, want 2 and 2 (one re-login, one retry)", logins, reads)
	}
}

// A second 403 after re-login is returned, not retried again.
func TestReadSecret_SecondForbiddenIsReturned(t *testing.T) {
	cleanBaoEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	var reads int
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"auth": map[string]interface{}{"client_token": "t"}})
	})
	mux.HandleFunc("/v1/secret/data/app/config", func(w http.ResponseWriter, r *http.Request) {
		reads++
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"errors": []string{"permission denied"}})
	})
	srv := newFakeServer(mux)
	defer srv.Close()

	c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: tokenFile, Logger: slog.Default(), transport: srv})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := c.ReadSecret("secret/data/app/config"); err == nil {
		t.Fatal("want an error when the retry is also refused")
	}
	if reads != 2 {
		t.Fatalf("reads = %d, want 2", reads)
	}
}

// A failed first login is not fatal: the client retries on first use.
func TestNew_KubeLoginFailureIsNotFatal(t *testing.T) {
	cleanBaoEnv(t)
	_, err := New(Config{Address: "http://127.0.0.1:1", KubeRole: "app-role",
		TokenPath: filepath.Join(t.TempDir(), "missing"), Logger: slog.Default()})
	if err != nil {
		t.Fatalf("New with a failing login: %v", err)
	}
}

// With Kubernetes auth, a token from the environment is never used, even
// when the first login fails.
func TestKubeAuthIgnoresEnvironmentToken(t *testing.T) {
	cleanBaoEnv(t)
	t.Setenv("VAULT_TOKEN", "ambient")
	t.Setenv("BAO_TOKEN", "ambient")
	var sawAmbient bool
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") == "ambient" {
			sawAmbient = true
		}
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"errors": []string{"permission denied"}})
	})
	srv := newFakeServer(mux)
	c, err := New(Config{Address: srv.URL, KubeRole: "app-role",
		TokenPath: filepath.Join(t.TempDir(), "missing"), Logger: slog.Default(), transport: srv})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := c.ReadSecret("secret/data/app/config"); err == nil {
		t.Fatal("read succeeded without a login")
	}
	if sawAmbient {
		t.Fatal("the environment token was sent")
	}
}

// A re-login does not send the expired token.
func TestReloginSendsNoToken(t *testing.T) {
	cleanBaoEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	var loginTokens []string
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
		loginTokens = append(loginTokens, r.Header.Get("X-Vault-Token"))
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"auth": map[string]interface{}{"client_token": "expired"}})
	})
	mux.HandleFunc("/v1/secret/data/app/config", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"errors": []string{"permission denied"}})
	})
	srv := newFakeServer(mux)
	c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: tokenFile, Logger: slog.Default(), transport: srv})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, _ = c.ReadSecret("secret/data/app/config")
	if len(loginTokens) != 2 {
		t.Fatalf("logins = %d, want 2", len(loginTokens))
	}
	for i, tok := range loginTokens {
		if tok != "" {
			t.Fatalf("login %d sent token %q", i+1, tok)
		}
	}
}

// A 403 on one request (a policy denial, say) must not take
// the working token away from other requests when the re-login fails.
func TestFailedReloginKeepsWorkingToken(t *testing.T) {
	cleanBaoEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	logins := 0
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
		logins++
		if logins > 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"auth": map[string]interface{}{"client_token": "good"}})
	})
	mux.HandleFunc("/v1/secret/data/app/denied", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"errors": []string{"permission denied"}})
	})
	mux.HandleFunc("/v1/secret/data/app/allowed", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") != "good" {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"errors": []string{"permission denied"}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"data": map[string]interface{}{"data": map[string]interface{}{"k": "v"}}})
	})
	srv := newFakeServer(mux)
	c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: tokenFile, Logger: slog.Default(), transport: srv})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := c.ReadSecret("secret/data/app/denied"); err == nil {
		t.Fatal("denied read succeeded")
	}
	if _, err := c.ReadSecret("secret/data/app/allowed"); err != nil {
		t.Fatalf("allowed read after a failed re-login: %v", err)
	}
}

// A caller whose 403 came with a token another caller has
// since replaced retries with the new token and does not log in again.
func TestReauthReusesTokenRefreshedByAnotherCaller(t *testing.T) {
	cleanBaoEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	logins := 0
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
		logins++
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"auth": map[string]interface{}{"client_token": "first"}})
	})
	srv := newFakeServer(mux)
	c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: tokenFile, Logger: slog.Default(), transport: srv})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	calls := 0
	err = c.withReauth(context.Background(), "test", func() error {
		calls++
		if calls == 1 {
			c.client.SetToken("refreshed-elsewhere")
			return fmt.Errorf("vault: Code: 403. permission denied")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("withReauth: %v", err)
	}
	if logins != 1 || calls != 2 {
		t.Fatalf("logins=%d calls=%d, want 1 (only New's) and 2", logins, calls)
	}
}

// With redirects disabled, neither the first login nor a re-login follows a
// redirect, which would resend the service-account JWT to another endpoint.
func TestLoginHonorsDisabledRedirects(t *testing.T) {
	cleanBaoEnv(t)
	t.Setenv("BAO_DISABLE_REDIRECTS", "true")
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	var followed int
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://elsewhere.test/v1/steal", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/v1/steal", func(w http.ResponseWriter, r *http.Request) {
		followed++
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"auth": map[string]interface{}{"client_token": "t"}})
	})
	mux.HandleFunc("/v1/secret/data/app/config", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"errors": []string{"permission denied"}})
	})
	srv := newFakeServer(mux)
	c, err := New(Config{Address: srv.URL, KubeRole: "app-role", TokenPath: tokenFile, Logger: slog.Default(), transport: srv})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, _ = c.ReadSecret("secret/data/app/config") // forces a re-login
	if followed != 0 {
		t.Fatalf("a login followed a redirect %d times", followed)
	}
}
