package natsconn

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// secretDir is a directory laid out as the kubelet mounts a Secret: each file
// links through ..data, which one rename moves to a new version.
type secretDir struct {
	t       *testing.T
	path    string
	version int
}

func newSecretDir(t *testing.T, username, password string) *secretDir {
	t.Helper()
	d := &secretDir{t: t, path: t.TempDir()}
	d.set(username, password)
	for _, f := range []string{"username", "password"} {
		if err := os.Symlink(filepath.Join("..data", f), filepath.Join(d.path, f)); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

func (d *secretDir) set(username, password string) {
	d.t.Helper()
	d.version++
	name := fmt.Sprintf("..v%d", d.version)
	if err := os.Mkdir(filepath.Join(d.path, name), 0o700); err != nil {
		d.t.Fatal(err)
	}
	for f, v := range map[string]string{"username": username, "password": password} {
		if err := os.WriteFile(filepath.Join(d.path, name, f), []byte(v), 0o600); err != nil {
			d.t.Fatal(err)
		}
	}
	tmp := filepath.Join(d.path, "..tmp")
	if err := os.Symlink(name, tmp); err != nil {
		d.t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(d.path, "..data")); err != nil {
		d.t.Fatal(err)
	}
}

// connectTo opens a connection through Connect to cs, keeping its log.
func connectTo(t *testing.T, cs *confServer, opts ...nats.Option) (*Conn, *logBuffer) {
	t.Helper()
	logs := &logBuffer{}
	c, err := Connect(nats.DefaultURL, t.Name(), slog.New(slog.NewTextHandler(logs, nil)),
		append([]nats.Option{nats.InProcessServer(cs), nats.ReconnectWait(50 * time.Millisecond)}, opts...)...)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(c.Close)
	return c, logs
}

func noPassword(t *testing.T, what, text string) {
	t.Helper()
	if strings.Contains(text, "s3cret") {
		t.Errorf("%s holds a password:\n%s", what, text)
	}
}

func loginGaugeValue(t *testing.T) float64 {
	return testutil.ToFloat64(loginGauge.WithLabelValues(t.Name()))
}

// The login from the directory gets in where one is required, under limits that
// allow only its own reply prefix, and a pull consumer works.
func TestConnectSendsLoginFromDirectory(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(map[string]string{
		"svc-a": `, permissions: { publish: [ "s.>", "$JS.API.>", "$JS.ACK.>" ], subscribe: [ "_INBOX_svc-a.>" ] }`,
	}, [2]string{"svc-a", "s3cret-one"}))
	cs.start()
	t.Setenv(CredentialsDirEnv, newSecretDir(t, "svc-a\n", "s3cret-one\n").path) // a trailing newline is not part of either

	c, logs := connectTo(t, cs)
	if !c.Connected() {
		t.Fatalf("not connected:\n%s", logs)
	}
	if got := c.NewInbox(); !strings.HasPrefix(got, "_INBOX_svc-a.") {
		t.Errorf("inbox = %q, want it under _INBOX_svc-a.", got)
	}
	js := newJS(t, c.Conn)
	addStream(t, js, 1)
	got := consume(t, js, "d", 1)
	publish(t, js, "m")
	waitUntil(t, 5*time.Second, func() bool { return got.has("m") }, "a message through the pull consumer")

	conns, err := cs.current().Connz(&server.ConnzOptions{Username: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(conns.Conns) != 1 || conns.Conns[0].AuthorizedUser != "svc-a" {
		t.Errorf("the server's client list = %+v, want one client logged in as svc-a", conns.Conns)
	}
	if g := loginGaugeValue(t); g != 1 {
		t.Errorf("natsconn_login = %v, want 1", g)
	}
	if v := cs.log.matching("Violation"); len(v) > 0 {
		t.Errorf("the login's own limits refused it: %q", v)
	}
	if strings.Contains(logs.String(), "sends no login") {
		t.Errorf("warned about a missing login:\n%s", logs)
	}
	noPassword(t, "the log", logs.String())
	noPassword(t, "the options", fmt.Sprintf("%+v", c.Opts))
}

func TestConnectWithoutLoginWarnsOnce(t *testing.T) {
	cs := newConfServer(t)
	cs.start()
	c, logs := connectTo(t, cs)
	if n := strings.Count(logs.String(), "sends no login"); n != 1 {
		t.Errorf("%d warnings, want 1:\n%s", n, logs)
	}
	if g := loginGaugeValue(t); g != 0 {
		t.Errorf("natsconn_login = %v, want 0", g)
	}
	if got := c.NewInbox(); !strings.HasPrefix(got, "_INBOX.") {
		t.Errorf("inbox = %q, want the default prefix", got)
	}
}

// A login given another way is a login: the gauge says so and nothing warns.
func TestConnectLoginFromOptionCounts(t *testing.T) {
	cs := newConfServer(t)
	cs.start()
	_, logs := connectTo(t, cs, nats.UserInfo("svc-a", "s3cret-one"))
	if g := loginGaugeValue(t); g != 1 {
		t.Errorf("natsconn_login = %v, want 1", g)
	}
	if strings.Contains(logs.String(), "sends no login") {
		t.Errorf("warned about a missing login:\n%s", logs)
	}
}

// Set and not usable is an error at start, never a connection without a login.
func TestConnectRefusesBadLogin(t *testing.T) {
	good := func(t *testing.T) string { return newSecretDir(t, "svc-a", "s3cret-one").path }
	files := func(username, password string) func(*testing.T) string {
		return func(t *testing.T) string { return newSecretDir(t, username, password).path }
	}
	for name, tc := range map[string]struct {
		dir  func(*testing.T) string
		url  string
		opts []nats.Option
	}{
		"empty variable":    {dir: func(*testing.T) string { return "" }},
		"no directory":      {dir: func(t *testing.T) string { return filepath.Join(t.TempDir(), "absent") }},
		"empty directory":   {dir: func(t *testing.T) string { return t.TempDir() }},
		"empty username":    {dir: files("", "s3cret-one")},
		"empty password":    {dir: files("svc-a", "\n")},
		"blank password":    {dir: files("svc-a", "  \n")},
		"dot in username":   {dir: files("svc.a", "s3cret-one")},
		"wildcard username": {dir: files(">", "s3cret-one")},
		"space in username": {dir: files("svc a", "s3cret-one")},
		"login in the URL":  {dir: good, url: "nats://other:s3cret-two@nats.test:4222"},
		"token in the URL":  {dir: good, url: "s3cret-two@nats.test:4222"},
		"login in option":   {dir: good, opts: []nats.Option{nats.UserInfo("other", "s3cret-two")}},
		"handler in option": {dir: good, opts: []nats.Option{nats.UserInfoHandler(func() (string, string) { return "o", "s3cret-two" })}},
		"token in option":   {dir: good, opts: []nats.Option{nats.Token("s3cret-two")}},
		"token handler":     {dir: good, opts: []nats.Option{nats.TokenHandler(func() string { return "s3cret-two" })}},
		"nkey in option":    {dir: good, opts: []nats.Option{nats.Nkey("s3cret-two", func([]byte) ([]byte, error) { return nil, nil })}},
		"jwt in option":     {dir: good, opts: []nats.Option{nats.UserJWT(func() (string, error) { return "s3cret-two", nil }, func([]byte) ([]byte, error) { return nil, nil })}},
		"prefix in option":  {dir: good, opts: []nats.Option{nats.CustomInboxPrefix("_OTHER")}},
	} {
		t.Run(name, func(t *testing.T) {
			cs := newConfServer(t)
			cs.start()
			t.Setenv(CredentialsDirEnv, tc.dir(t))
			url := tc.url
			if url == "" {
				url = nats.DefaultURL
			}
			logs := &logBuffer{}
			c, err := Connect(url, t.Name(), slog.New(slog.NewTextHandler(logs, nil)),
				append([]nats.Option{nats.InProcessServer(cs)}, tc.opts...)...)
			if err == nil {
				c.Close()
				t.Fatal("Connect succeeded")
			}
			if name == "empty variable" && !strings.Contains(err.Error(), "set but empty") {
				t.Errorf("the error does not say the variable is empty: %v", err)
			}
			if !strings.Contains(err.Error(), CredentialsDirEnv) {
				t.Errorf("the error does not name %s: %v", CredentialsDirEnv, err)
			}
			noPassword(t, "the error", err.Error())
			noPassword(t, "the log", logs.String())
		})
	}
}

// A Secret replaced between two reads must not pair one user's name with
// another's password. Pipes stand in for the files, so that each read of the
// username gives the next version.
func TestReadLoginRefusesASecretThatChangesMeanwhile(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"username", "password"} {
		if err := syscall.Mkfifo(filepath.Join(dir, f), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	go func() {
		for _, w := range [][2]string{{"username", "svc-a"}, {"password", "s3cret-two"}, {"username", "svc-b"}} {
			_ = os.WriteFile(filepath.Join(dir, w[0]), []byte(w[1]), 0o600)
		}
	}()
	_, _, err := readLogin(dir)
	if err == nil || !strings.Contains(err.Error(), "changed while") {
		t.Fatalf("err = %v, want one that says the username changed", err)
	}
}

// With the Secret's keys swapped, the password stands where the name belongs.
// Neither file may reach the log, at start or when they change.
func TestConnectLogsNothingFromSwappedFiles(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(map[string]string{
		"s3cret-one": `, permissions: { subscribe: { deny: "_INBOX_s3cret-one.no" } }`,
	}, [2]string{"s3cret-one", "svc-a"}))
	cs.start()
	dir := newSecretDir(t, "s3cret-one", "svc-a")
	t.Setenv(CredentialsDirEnv, dir.path)
	c, logs := connectTo(t, cs)
	id, err := c.GetClientID()
	if err != nil {
		t.Fatal(err)
	}
	// The name is part of the reply subjects, which async errors quote.
	if _, err := c.SubscribeSync("_INBOX_s3cret-one.no"); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, func() bool { return strings.Contains(logs.String(), "_INBOX_<login>.no") }, "the refused subscription in the log")

	dir.set("s3cret-two", "svc-a")
	if err := cs.current().DisconnectClientByID(id); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, func() bool { return strings.Contains(logs.String(), "nats username changed") }, "the line about the change")
	noPassword(t, "the log", logs.String())
}

// A new password needs no restart, in the order a rotation takes: the server
// has it first, the service is refused for a while, and its files follow.
func TestConnectPasswordChangedWhileConnected(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(nil, [2]string{"svc-a", "s3cret-one"}))
	cs.start()
	dir := newSecretDir(t, "svc-a", "s3cret-one")
	t.Setenv(CredentialsDirEnv, dir.path)
	c, logs := connectTo(t, cs)
	js := newJS(t, c.Conn)
	addStream(t, js, 1)
	got := consume(t, js, "d", 1)

	cs.write("nats-auth/auth.conf", users(nil, [2]string{"svc-a", "s3cret-two"}))
	cs.reload()
	refused := func() int { return len(cs.log.matching("authentication error", `"svc-a"`)) }
	waitUntil(t, 5*time.Second, func() bool { return !c.Connected() && refused() >= 5 }, "the old password to be refused again and again")
	// The first line may be the eviction itself; the others are refused attempts.
	said := func() int { return strings.Count(strings.ToLower(logs.String()), "authorization violation") }
	waitUntil(t, 5*time.Second, func() bool { return said() >= 3 }, "the refused attempts in the log")

	dir.set("svc-a", "s3cret-two")
	waitUntil(t, 5*time.Second, c.Connected, "a connection with the new password")
	publish(t, js, "m")
	waitUntil(t, 5*time.Second, func() bool { return got.has("m") }, "the same consumer to deliver")
	noPassword(t, "the log", logs.String())
}

// Refused at start, a service waits for its login to be accepted, and says why.
func TestConnectRefusedAtStartKeepsTrying(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(nil, [2]string{"other", "s3cret-other"}))
	cs.start()
	t.Setenv(CredentialsDirEnv, newSecretDir(t, "svc-a", "s3cret-one").path)
	c, logs := connectTo(t, cs)
	refusedOnce(t, cs, c, logs)

	cs.write("nats-auth/auth.conf", users(nil, [2]string{"svc-a", "s3cret-one"}))
	cs.reload()
	waitUntil(t, 5*time.Second, c.Connected, "a connection once the server knows the login")
	noPassword(t, "the log", logs.String())
}

func refusedOnce(t *testing.T, cs *confServer, c *Conn, logs *logBuffer) {
	t.Helper()
	line := "nats refused the login"
	waitUntil(t, 10*time.Second, func() bool { return strings.Contains(logs.String(), line) }, "a line that says so")
	seen := len(cs.log.matching("authentication error"))
	waitUntil(t, 5*time.Second, func() bool { return len(cs.log.matching("authentication error")) >= seen+10 }, "repeated refusals")
	if c.Connected() {
		t.Fatal("Connected() = true for a refused login")
	}
	if n := strings.Count(logs.String(), line); n != 1 {
		t.Errorf("%d lines say the login was refused, want 1:\n%s", n, logs)
	}
}

// The same when the server was down at start and refuses the login once it is
// up, which nats.go reports to no handler.
func TestConnectRefusedOnceServerIsUp(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(nil, [2]string{"other", "s3cret-other"}))
	t.Setenv(CredentialsDirEnv, newSecretDir(t, "svc-a", "s3cret-one").path)
	c, logs := connectTo(t, cs)
	if strings.Contains(logs.String(), "nats refused the login") {
		t.Fatalf("a server that is down refused a login:\n%s", logs)
	}
	cs.start()
	refusedOnce(t, cs, c, logs)
	noPassword(t, "the log", logs.String())
}

// One refusal is enough: here the login works from the second attempt on.
func TestConnectRefusedOnlyOnce(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(nil, [2]string{"svc-a", "s3cret-two"}))
	cs.start()
	dir := newSecretDir(t, "svc-a", "s3cret-one")
	t.Setenv(CredentialsDirEnv, dir.path)
	c, logs := connectTo(t, cs)
	dir.set("svc-a", "s3cret-two")
	waitUntil(t, 10*time.Second, c.Connected, "the new password to be accepted")
	if n := len(cs.log.matching("authentication error")); n != 1 {
		// The second attempt follows at once and may beat the new file.
		t.Logf("the server refused %d attempts", n)
	}
	if n := strings.Count(logs.String(), "nats refused the login"); n != 1 {
		t.Errorf("%d lines say the login was refused, want 1:\n%s", n, logs)
	}
}

// A server that was only down has refused nothing.
func TestConnectLateServerIsNotARefusal(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(nil, [2]string{"svc-a", "s3cret-one"}))
	t.Setenv(CredentialsDirEnv, newSecretDir(t, "svc-a", "s3cret-one").path)
	c, logs := connectTo(t, cs)
	time.Sleep(2 * refusalPoll)
	cs.start()
	waitUntil(t, 10*time.Second, c.Connected, "the connect")
	time.Sleep(2 * refusalPoll)
	if strings.Contains(logs.String(), "nats refused the login") {
		t.Errorf("no login was refused, but the log says so:\n%s", logs)
	}
}

// Files that vanish, or name another user, do not take down a login that works.
func TestConnectKeepsLastGoodLogin(t *testing.T) {
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(nil, [2]string{"svc-a", "s3cret-one"}))
	cs.start()
	dir := newSecretDir(t, "svc-a", "s3cret-one")
	t.Setenv(CredentialsDirEnv, dir.path)
	c, logs := connectTo(t, cs)

	drop := func(line string) {
		t.Helper()
		id, err := c.GetClientID()
		if err != nil {
			t.Fatal(err)
		}
		if err := cs.current().DisconnectClientByID(id); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, 5*time.Second, func() bool {
			now, err := c.GetClientID()
			return err == nil && now != id && c.Connected() && strings.Contains(logs.String(), line)
		}, "a reconnect with the last login, and the line "+line)
	}
	dir.set("svc-b", "s3cret-two")
	drop("nats username changed")
	if err := os.Remove(filepath.Join(dir.path, "password")); err != nil {
		t.Fatal(err)
	}
	drop("nats login could not be read again")
	noPassword(t, "the log", logs.String())
}
