package bao

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// socketPath returns a short path: a unix socket's name is limited to about 100 bytes.
func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "bao")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "s")
}

// cleanBaoEnv removes every BAO_ and VAULT_ variable for the test, since the
// SDK configures its client from them, and turns its retries off. A test that
// sets one of its own does so after this.
func cleanBaoEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "BAO_") || strings.HasPrefix(name, "VAULT_") {
			// Setenv restores the value after the test. Unset, not empty: an
			// empty BAO_ variable still hides the VAULT_ one.
			t.Setenv(name, "")
			_ = os.Unsetenv(name)
		}
	}
	t.Setenv("BAO_MAX_RETRIES", "0")
}

func jwtFile(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte("service-account-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// Every way of giving a unix address must send both the Kubernetes login and
// the reads to the socket. Nothing listens on it, so each request fails with
// the dialer naming the path: this runs where binding a socket is not allowed.
func TestUnixSocketAddressIsDialled(t *testing.T) {
	for name, set := range map[string]func(t *testing.T, cfg *Config, addr string){
		"Config.Address":   func(_ *testing.T, cfg *Config, addr string) { cfg.Address = addr },
		"VAULT_ADDR":       func(t *testing.T, _ *Config, addr string) { t.Setenv("VAULT_ADDR", addr) },
		"VAULT_AGENT_ADDR": func(t *testing.T, _ *Config, addr string) { t.Setenv("VAULT_AGENT_ADDR", addr) },
	} {
		t.Run(name, func(t *testing.T) {
			cleanBaoEnv(t)
			path := socketPath(t)
			cfg := Config{KubeRole: "svc", TokenPath: jwtFile(t), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			set(t, &cfg, "unix://"+path)

			c, err := New(cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			want := "dial unix " + path
			if err := c.authenticate(context.Background()); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("login error = %v, want %q", err, want)
			}
			if _, err := c.ReadSecret("secret/data/app"); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("read error = %v, want %q", err, want)
			}
		})
	}
}

// The same through a real socket: login, read, write, and the re-login after a 403.
func TestUnixSocketLoginReadWrite(t *testing.T) {
	cleanBaoEnv(t)
	path := socketPath(t)
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Skipf("cannot bind a unix socket here: %v", err)
	}

	logins := 0
	revoked := false
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/kubernetes/login", func(w http.ResponseWriter, r *http.Request) {
		logins++
		revoked = false
		_ = json.NewEncoder(w).Encode(map[string]any{"auth": map[string]any{"client_token": "issued"}})
	})
	mux.HandleFunc("/v1/secret/data/app", func(w http.ResponseWriter, r *http.Request) {
		if revoked || r.Header.Get("X-Vault-Token") != "issued" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"data": map[string]any{"key": "v"}}})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })

	c, err := New(Config{Address: "unix://" + path, KubeRole: "svc", TokenPath: jwtFile(t), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	data, err := c.ReadSecret("secret/data/app")
	if err != nil || data["key"] != "v" {
		t.Fatalf("ReadSecret = %v, %v", data, err)
	}
	if err := c.WriteSecret("secret/data/app", map[string]any{"key": "w"}); err != nil {
		t.Fatalf("WriteSecret: %v", err)
	}
	revoked = true
	if _, err := c.ReadSecret("secret/data/app"); err != nil {
		t.Fatalf("ReadSecret after a 403: %v", err)
	}
	if logins != 2 {
		t.Fatalf("logins = %d, want 2", logins)
	}
}
