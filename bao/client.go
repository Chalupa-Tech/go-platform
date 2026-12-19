// Package bao is the OpenBao client the services share: KV v2 reads and
// writes, authenticated by a Kubernetes service-account login or a static
// token, with one re-login and retry when a request is refused with 403.
// The Context forms end every request, the re-login and the retry included,
// when their context does.
package bao

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/Chalupa-Tech/go-platform/telemetry"
	openbao "github.com/openbao/openbao/api/v2"
)

// DefaultTokenPath is where Kubernetes mounts a pod's service-account token.
const DefaultTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"

// Client wraps the OpenBao API client for KV v2 operations.
// When using K8s auth, it automatically re-authenticates on 403 errors.
type Client struct {
	client       *openbao.Client
	logger       *slog.Logger
	kubeRole     string // empty when using static token auth
	kubeAuthPath string
	tokenPath    string
	config       *openbao.Config // for login clients; Clone drops settings such as DisableRedirects
	loginTurn    chan struct{}   // holds a value while a re-login runs
}

// Config holds the configuration for creating a vault client.
type Config struct {
	// Address is the OpenBao server address (e.g., "https://openbao.example.com:8200").
	// Falls back to VAULT_ADDR env var.
	Address string

	// Token is a static token for local development.
	// Falls back to VAULT_TOKEN env var. Ignored when K8s auth is used.
	Token string

	// KubeRole is the OpenBao Kubernetes auth role name.
	// When set, K8s auth is used instead of token auth.
	KubeRole string

	// KubeAuthPath is the mount path for K8s auth (default: "kubernetes").
	KubeAuthPath string

	// TokenPath is the service-account token file posted at login
	// (default: the token Kubernetes mounts in every pod).
	TokenPath string

	Logger *slog.Logger

	// transport replaces the HTTP transport, for tests.
	transport http.RoundTripper
}

// New creates a new OpenBao client with either K8s or token authentication.
// For K8s auth, the initial authentication is attempted but failure is non-fatal;
// the client will retry on the first operation that needs vault access.
func New(cfg Config) (*Client, error) {
	return NewContext(context.Background(), cfg)
}

// NewContext is New with the initial K8s login ending when ctx does.
// ctx bounds that login only: the client does not keep it.
// A login cut short is non-fatal, as any failed initial login is.
func NewContext(ctx context.Context, cfg Config) (*Client, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	vaultCfg := openbao.DefaultConfig()
	if cfg.Address != "" {
		vaultCfg.Address = cfg.Address
	}

	if cfg.transport != nil && vaultCfg.HttpClient != nil {
		vaultCfg.HttpClient.Transport = cfg.transport
	}

	if err := dialUnixSocket(vaultCfg); err != nil {
		return nil, fmt.Errorf("creating vault client: %w", err)
	}

	// Wrap the Vault HTTP client transport for OTel span propagation, and cap
	// every response body. The login clients share this HTTP client.
	if vaultCfg.HttpClient != nil {
		vaultCfg.HttpClient.Transport = cappedTransport{telemetry.Transport(vaultCfg.HttpClient.Transport)}
	}

	raw, err := openbao.NewClient(vaultCfg)
	if err != nil {
		return nil, fmt.Errorf("creating vault client: %w", err)
	}

	authPath := cfg.KubeAuthPath
	if authPath == "" {
		authPath = "kubernetes"
	}

	tokenPath := cfg.TokenPath
	if tokenPath == "" {
		tokenPath = DefaultTokenPath
	}

	c := &Client{
		client:       raw,
		config:       vaultCfg,
		logger:       logger,
		kubeRole:     cfg.KubeRole,
		kubeAuthPath: authPath,
		tokenPath:    tokenPath,
		loginTurn:    make(chan struct{}, 1),
	}

	if cfg.KubeRole != "" {
		// The SDK picks up BAO_TOKEN or VAULT_TOKEN from the environment.
		// With Kubernetes auth only a login's token may be used, even when
		// the first login fails.
		raw.ClearToken()
		if err := c.authenticate(ctx); err != nil {
			// Non-fatal: log and continue. First vault operation will trigger re-auth.
			logger.Warn("initial vault auth failed, will retry on first operation", "error", err)
		} else {
			logger.Info("authenticated to vault via kubernetes", "role", cfg.KubeRole)
		}
	} else {
		token := cfg.Token
		if token == "" {
			token = os.Getenv("VAULT_TOKEN")
		}
		if token != "" {
			raw.SetToken(token)
			logger.Info("authenticated to vault via token")
		} else {
			return nil, fmt.Errorf("no vault authentication method configured (set VAULT_TOKEN or KubeRole)")
		}
	}

	return c, nil
}

// dialUnixSocket handles a unix:// address (from Config, VAULT_ADDR or the
// agent address) before the transport is wrapped. The SDK sets a socket up by
// editing the concrete *http.Transport, and does so again for every client made
// from the configuration, the login client included; neither works on a wrapped
// transport. So the dialer is set here once, and the address is replaced with
// the one the SDK would itself send requests to.
func dialUnixSocket(cfg *openbao.Config) error {
	address := cfg.Address
	if cfg.AgentAddress != "" {
		address = cfg.AgentAddress
	}
	if !strings.HasPrefix(address, "unix://") {
		return nil
	}
	u, err := cfg.ParseAddress(address)
	if err != nil {
		return err
	}
	cfg.Address = u.String()
	cfg.AgentAddress = ""
	return nil
}

// authenticate performs K8s auth and sets the client token.
// The login goes out on a private client with no token, so it
// never carries a stale or ambient token, and requests running meanwhile keep
// the current one. The shared token changes only after a successful login.
func (c *Client) authenticate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("k8s login: %w", err)
	}

	jwt, err := os.ReadFile(c.tokenPath)
	if err != nil {
		return fmt.Errorf("reading service account token: %w", err)
	}

	// Built from the original configuration, not Clone, which drops
	// DisableRedirects: a followed redirect would resend the JWT elsewhere.
	login, err := openbao.NewClient(c.config)
	if err != nil {
		return fmt.Errorf("k8s login: creating client: %w", err)
	}
	login.ClearToken()

	path := fmt.Sprintf("auth/%s/login", c.kubeAuthPath)
	resp, err := login.Logical().WriteWithContext(ctx, path, map[string]interface{}{
		"role": c.kubeRole,
		"jwt":  string(jwt),
	})
	if err != nil {
		return fmt.Errorf("k8s login: %w", err)
	}
	if resp == nil || resp.Auth == nil {
		return fmt.Errorf("k8s login returned no auth info")
	}

	c.client.SetToken(resp.Auth.ClientToken)
	return nil
}

// is403 checks if an error is a vault 403 permission denied response.
func is403(err error) bool {
	if err == nil {
		return false
	}
	// A 403 whose body is over the limit, or breaks off, has no ResponseError.
	var unread forbiddenReadError
	if errors.As(err, &unread) {
		return true
	}
	var tooLarge responseTooLargeError
	if errors.As(err, &tooLarge) {
		return tooLarge.status == http.StatusForbidden
	}
	if respErr, ok := err.(*openbao.ResponseError); ok {
		return respErr.StatusCode == http.StatusForbidden
	}
	// Fallback: check error string for cases where the error isn't typed.
	return strings.Contains(err.Error(), "Code: 403")
}

// withReauth runs fn, and if it returns a 403, re-authenticates and retries once.
// Only applies when using K8s auth (kubeRole is set).
// fn must make its request with ctx.
func (c *Client) withReauth(ctx context.Context, op string, fn func() error) error {
	used := c.client.Token()
	err := fn()
	if err == nil || c.kubeRole == "" || !is403(err) {
		return err
	}

	if authErr := c.replaceToken(ctx, op, used); authErr != nil {
		return fmt.Errorf("%s failed (re-auth also failed: %w): %w", op, authErr, err)
	}

	return fn()
}

// replaceToken logs in again after a request made with the token used was
// refused. Re-logins are serialized: a caller whose 403 came with a token that
// another caller has since replaced keeps the new one instead of logging in.
// Waiting for another caller's login ends when ctx does.
func (c *Client) replaceToken(ctx context.Context, op, used string) error {
	select {
	case c.loginTurn <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("waiting for another re-login: %w", ctx.Err())
	}
	defer func() { <-c.loginTurn }()

	if c.client.Token() != used {
		return nil
	}
	c.logger.Info("vault token expired, re-authenticating", "operation", op)
	if err := c.authenticate(ctx); err != nil {
		return err
	}
	c.logger.Info("vault re-authentication successful")
	return nil
}

// ended makes err wrap ctx's error once ctx has ended. The library can lose it:
// a 404 whose body stalls comes back as a closed-connection error, for one.
func ended(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return fmt.Errorf("%w: %w", ctxErr, err)
	}
	return err
}

// ReadSecret reads a KV v2 secret and returns the data map.
// The path is the logical KV v2 path, including "data/" (e.g., "secret/data/<app>/<name>").
func (c *Client) ReadSecret(path string) (map[string]interface{}, error) {
	return c.ReadSecretContext(context.Background(), path)
}

// ReadSecretContext is ReadSecret ending when ctx does, with an error that
// wraps ctx's. Each request also keeps the OpenBao library's own timeout (60 s
// unless BAO_CLIENT_TIMEOUT says otherwise) when ctx allows longer.
// Two things before a request do not watch ctx: reading the service-account
// token file for a re-login, and the library's DNS SRV lookup, which runs only
// with BAO_SRV_LOOKUP set.
func (c *Client) ReadSecretContext(ctx context.Context, path string) (map[string]interface{}, error) {
	var secret *openbao.Secret

	err := c.withReauth(ctx, "read "+path, func() error {
		var readErr error
		secret, readErr = c.client.Logical().ReadWithContext(ctx, path)
		return readErr
	})
	if err != nil {
		return nil, fmt.Errorf("reading secret at %s: %w", path, ended(ctx, err))
	}
	if secret == nil || secret.Data == nil {
		return nil, ended(ctx, fmt.Errorf("no secret found at %s", path))
	}

	// KV v2 wraps data in a "data" key.
	data, ok := secret.Data["data"].(map[string]interface{})
	if !ok {
		return nil, ended(ctx, fmt.Errorf("unexpected secret format at %s (missing data envelope)", path))
	}

	return data, nil
}

// WriteSecret writes data to a KV v2 secret path.
// The path is the logical KV v2 path, including "data/".
func (c *Client) WriteSecret(path string, data map[string]interface{}) error {
	return c.WriteSecretContext(context.Background(), path, data)
}

// WriteSecretContext is WriteSecret ending when ctx does, with an error that
// wraps ctx's. A write ctx cuts short may still have been stored: the server
// can have the request when the caller stops waiting for the answer.
func (c *Client) WriteSecretContext(ctx context.Context, path string, data map[string]interface{}) error {
	payload := map[string]interface{}{
		"data": data,
	}

	err := c.withReauth(ctx, "write "+path, func() error {
		_, writeErr := c.client.Logical().WriteWithContext(ctx, path, payload)
		return writeErr
	})
	if err != nil {
		return fmt.Errorf("writing secret at %s: %w", path, ended(ctx, err))
	}

	c.logger.Info("wrote secret to vault", "path", path)
	return nil
}
