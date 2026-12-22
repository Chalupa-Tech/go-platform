package natsconn

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// These tests hold the server behaviour that the cluster's move to logins
// relies on (chalupa-brain, workstreams/data-boundaries/briefs/
// 2026-12-nats-accounts.md). The server version in go.mod follows the one the
// cluster runs, so an upgrade that changes any of it fails here first.
//
// Each server runs from real config files laid out as the chart lays them out:
// etc/nats-config/nats.conf includes ../nats-auth/auth.conf and, in its cluster
// block, ../nats-auth/cluster.conf.

// noRules is an auth.conf before logins are required.
const noRules = "# no rules yet\n"

// serverLog keeps every line a server logs, debug included.
type serverLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *serverLog) add(level, format string, v ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, "["+level+"] "+fmt.Sprintf(format, v...))
}
func (l *serverLog) Noticef(f string, v ...any) { l.add("INF", f, v...) }
func (l *serverLog) Warnf(f string, v ...any)   { l.add("WRN", f, v...) }
func (l *serverLog) Fatalf(f string, v ...any)  { l.add("FTL", f, v...) }
func (l *serverLog) Errorf(f string, v ...any)  { l.add("ERR", f, v...) }
func (l *serverLog) Debugf(f string, v ...any)  { l.add("DBG", f, v...) }
func (l *serverLog) Tracef(f string, v ...any)  { l.add("TRC", f, v...) }

// matching returns the lines that contain every part.
func (l *serverLog) matching(parts ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, line := range l.lines {
		if !slices.ContainsFunc(parts, func(p string) bool { return !strings.Contains(line, p) }) {
			out = append(out, line)
		}
	}
	return out
}

// confServer is a server run from config files, which it can reload. Clients
// reach it in process, so it needs no port.
type confServer struct {
	t    *testing.T
	root string
	log  *serverLog
	port int // listen for clients here too, which a server must do before it starts its routes

	mu  sync.Mutex
	srv *server.Server
}

func newConfServer(t *testing.T) *confServer {
	t.Helper()
	cs := &confServer{t: t, root: t.TempDir(), log: &serverLog{}}
	cs.write("nats-config/nats.conf", cs.mainConf(""))
	cs.write("nats-auth/auth.conf", noRules)
	t.Cleanup(cs.stop)
	return cs
}

// mainConf is the part of nats.conf that never changes, plus extra.
func (cs *confServer) mainConf(extra string) string {
	return fmt.Sprintf("jetstream { store_dir: %q }\ninclude ../nats-auth/auth.conf\n%s",
		filepath.Join(cs.root, "data"), extra)
}

func (cs *confServer) write(name, content string) {
	cs.t.Helper()
	path := filepath.Join(cs.root, "etc", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		cs.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		cs.t.Fatal(err)
	}
}

// options reads the config files as the server's own reload does.
func (cs *confServer) options() (*server.Options, error) {
	opts, err := server.ProcessConfigFile(filepath.Join(cs.root, "etc/nats-config/nats.conf"))
	if err != nil {
		return nil, err
	}
	opts.NoSigs, opts.NoLog, opts.DontListen = true, true, cs.port == 0
	if cs.port != 0 {
		opts.Host, opts.Port = "127.0.0.1", cs.port
	}
	return opts, nil
}

func (cs *confServer) start() {
	cs.t.Helper()
	opts, err := cs.options()
	if err != nil {
		cs.t.Fatalf("config: %v", err)
	}
	srv, err := server.NewServer(opts)
	if err != nil {
		cs.t.Fatalf("new server: %v", err)
	}
	srv.SetLogger(cs.log, true, false)
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		cs.t.Fatalf("server not ready:\n%s", strings.Join(cs.log.matching(), "\n"))
	}
	cs.mu.Lock()
	cs.srv = srv
	cs.mu.Unlock()
}

func (cs *confServer) current() *server.Server {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.srv
}

func (cs *confServer) stop() {
	cs.mu.Lock()
	srv := cs.srv
	cs.srv = nil
	cs.mu.Unlock()
	if srv != nil {
		srv.Shutdown()
		srv.WaitForShutdown()
	}
}

// tryReload applies the config files, once the server is quiet. A reload writes
// each account's service imports with the values they had, without the lock a
// JetStream API request reads them under; that is harmless to the server and a
// failure to the race detector. Reading the client list takes each client's
// lock after its last request, which puts the two in order.
func (cs *confServer) tryReload() error {
	opts, err := cs.options()
	if err != nil {
		return err
	}
	srv := cs.current()
	time.Sleep(100 * time.Millisecond)
	if _, err := srv.Connz(nil); err != nil {
		return err
	}
	return srv.ReloadOptions(opts)
}

func (cs *confServer) reload() {
	cs.t.Helper()
	if err := cs.tryReload(); err != nil {
		cs.t.Fatalf("reload: %v", err)
	}
}

// InProcessConn implements nats.InProcessConnProvider.
func (cs *confServer) InProcessConn() (net.Conn, error) {
	srv := cs.current()
	if srv == nil {
		return nil, errors.New("test server is stopped")
	}
	pipe, err := srv.InProcessConn()
	if err != nil {
		return nil, err
	}
	return buffered(pipe)
}

// buffered puts a kernel socket pair in front of an in-memory pipe. A server
// that refuses a login writes its error while the client is still writing, and
// on a bare pipe the two wait for each other until a write deadline; a socket,
// like TCP, buffers both.
func buffered(pipe net.Conn) (net.Conn, error) {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		return nil, fmt.Errorf("socketpair: %w", err)
	}
	var ends [2]net.Conn
	for i, fd := range fds {
		f := os.NewFile(uintptr(fd), "socketpair")
		ends[i], err = net.FileConn(f) // a duplicate, so f is closed either way
		_ = f.Close()
		if err != nil {
			return nil, fmt.Errorf("socketpair: %w", err)
		}
	}
	client, relay := ends[0], ends[1].(*net.UnixConn)
	go func() {
		_, _ = io.Copy(pipe, relay)
		_ = pipe.Close()
		_, _ = io.Copy(io.Discard, relay)
		_ = relay.Close()
	}()
	go func() {
		_, _ = io.Copy(relay, pipe)
		_ = relay.CloseWrite()
	}()
	return client, nil
}

// users renders an authorization block, one login per name:password pair, each
// with the permissions in perms if it names one.
func users(perms map[string]string, logins ...[2]string) string {
	var b strings.Builder
	b.WriteString("authorization {\n  users = [\n")
	for _, l := range logins {
		fmt.Fprintf(&b, "    { user: %q, password: %q %s }\n", l[0], l[1], perms[l[0]])
	}
	b.WriteString("  ]\n}\n")
	return b.String()
}

// peer is a plain nats.go connection that counts what happens to it. It keeps
// trying after a refusal, as Connect does.
type peer struct {
	*nats.Conn
	drops   atomic.Int64
	refused atomic.Int64
}

func dialPeer(t *testing.T, cs *confServer, opts ...nats.Option) *peer {
	t.Helper()
	p := &peer{}
	all := append([]nats.Option{
		nats.Name(t.Name()),
		nats.InProcessServer(cs),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(50 * time.Millisecond),
		nats.IgnoreAuthErrorAbort(),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { p.drops.Add(1) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrAuthorization) {
				p.refused.Add(1)
			}
		}),
	}, opts...)
	nc, err := nats.Connect(nats.DefaultURL, all...)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	p.Conn = nc
	t.Cleanup(nc.Close)
	return p
}

func newJS(t *testing.T, nc *nats.Conn) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(nc, jetstream.WithDefaultTimeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	return js
}

// addStream creates the stream S, asking again while a new cluster has no
// leader: a request sent then is never answered.
func addStream(t *testing.T, js jetstream.JetStream, replicas int) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = js.CreateStream(ctx, jetstream.StreamConfig{
			Name: "S", Subjects: []string{"s.>"}, Replicas: replicas, Storage: jetstream.FileStorage,
		})
		cancel()
		if err == nil {
			return
		}
	}
	t.Fatalf("create stream: %v", err)
}

// received collects the messages a durable delivers.
type received struct {
	mu   sync.Mutex
	seen map[string]int
}

func (r *received) has(body string) bool { return r.count(body) > 0 }

func (r *received) count(body string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seen[body]
}

// consume reads the stream through a durable pull consumer for the whole test.
func consume(t *testing.T, js jetstream.JetStream, durable string, replicas int) *received {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cons, err := js.CreateOrUpdateConsumer(ctx, "S", jetstream.ConsumerConfig{
		Durable: durable, AckPolicy: jetstream.AckExplicitPolicy, Replicas: replicas,
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	r := &received{seen: map[string]int{}}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		r.mu.Lock()
		r.seen[string(m.Data())]++
		r.mu.Unlock()
		_ = m.Ack()
	})
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	t.Cleanup(cc.Stop)
	return r
}

func publish(t *testing.T, js jetstream.JetStream, body string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := js.Publish(ctx, "s.x", []byte(body), jetstream.WithRetryAttempts(20)); err != nil {
		t.Fatalf("publish %s: %v", body, err)
	}
}

// A service that already sends its login keeps its connection, and its durable
// keeps delivering, when a reload starts to require logins. Every other client
// is dropped. A reload back to an open server lets them in again, and drops each
// client that sent a login once: its user is gone, which the server takes for a
// move to another account.
func TestServerLoginsTurnedOnByReload(t *testing.T) {
	t.Parallel()
	cs := newConfServer(t)
	cs.start() // an included auth.conf with only a comment loads

	valid := dialPeer(t, cs, nats.UserInfo("svc-a", "right-password"))
	wrong := dialPeer(t, cs, nats.UserInfo("svc-a", "wrong-password"))
	unknown := dialPeer(t, cs, nats.UserInfo("nobody", "some-password"))
	none := dialPeer(t, cs)

	js := newJS(t, valid.Conn)
	addStream(t, js, 1)
	got := consume(t, js, "d", 1)
	publish(t, js, "before")
	waitUntil(t, 5*time.Second, func() bool { return got.has("before") }, "the message before the reload")
	cid, err := valid.GetClientID()
	if err != nil {
		t.Fatal(err)
	}

	cs.write("nats-auth/auth.conf", users(nil, [2]string{"svc-a", "right-password"}))
	cs.reload()
	for name, p := range map[string]*peer{"wrong": wrong, "unknown": unknown, "none": none} {
		waitUntil(t, 5*time.Second, func() bool { return !p.IsConnected() && p.refused.Load() >= 3 }, name+" refused over and over")
	}
	publish(t, js, "required")
	waitUntil(t, 5*time.Second, func() bool { return got.has("required") }, "the message after the reload")

	for _, want := range []string{
		`authentication error - User "svc-a"`,
		`authentication error - User "nobody"`,
		`authentication error`, // a client that sends none
	} {
		var lines []string
		for _, l := range cs.log.matching("[ERR]", want) {
			if strings.HasSuffix(l, " - "+want) {
				lines = append(lines, l)
			}
		}
		if len(lines) == 0 {
			t.Errorf("no log line ends in %q", want)
			continue
		}
		t.Logf("refusal line: %s", lines[0])
	}

	// Limits reach a connected client without dropping it.
	cs.write("nats-auth/auth.conf", users(map[string]string{
		"svc-a": `, permissions: { publish: [ "s.>", "$JS.API.>", "$JS.ACK.>" ] }`,
	}, [2]string{"svc-a", "right-password"}, [2]string{"svc-b", "other-password"}))
	cs.reload()
	other := dialPeer(t, cs, nats.UserInfo("svc-b", "other-password"))
	sub, err := other.SubscribeSync("not.allowed")
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(other.Flush(), valid.Publish("not.allowed", []byte("refused")), valid.Flush(),
		other.Publish("not.allowed", []byte("control"))); err != nil {
		t.Fatal(err)
	}
	if m, err := sub.NextMsg(5 * time.Second); err != nil || string(m.Data) != "control" {
		t.Errorf("first message on the limited subject = %v (%v), want only the one from the login that may publish it", m, err)
	}
	waitUntil(t, 5*time.Second, func() bool {
		return len(cs.log.matching("[ERR]", "Publish Violation", `"not.allowed"`)) > 0
	}, "the new limit to be enforced")
	publish(t, js, "limited")
	waitUntil(t, 5*time.Second, func() bool { return got.has("limited") }, "the message after the limits")

	if n := valid.drops.Load(); n != 0 {
		t.Errorf("the client with a valid login was dropped %d times", n)
	}
	if now, err := valid.GetClientID(); err != nil || now != cid {
		t.Errorf("client id = %d (%v), want %d kept", now, err, cid)
	}
	if lines := cs.log.matching("-password"); len(lines) > 0 {
		t.Errorf("the server log holds a password: %q", lines)
	}

	cs.write("nats-auth/auth.conf", noRules)
	cs.reload()
	for name, p := range map[string]*peer{"wrong": wrong, "unknown": unknown, "none": none} {
		waitUntil(t, 5*time.Second, p.IsConnected, name+" back on an open server")
	}
	publish(t, js, "open again")
	waitUntil(t, 5*time.Second, func() bool { return got.has("open again") }, "the message on the open server")

	if n := valid.drops.Load(); n != 1 {
		t.Errorf("the client with a login was dropped %d times by the reload back, want 1", n)
	}
}

// While a rollout gives the members a config that includes a file the old pods
// do not mount, their reload fails and changes nothing.
func TestServerReloadWithMissingIncludeKeepsRunning(t *testing.T) {
	t.Parallel()
	cs := newConfServer(t)
	cs.start()
	p := dialPeer(t, cs)
	js := newJS(t, p.Conn)
	addStream(t, js, 1)

	cs.write("nats-config/nats.conf", cs.mainConf("include ../not-mounted/auth.conf\n"))
	if err := cs.current().Reload(); err == nil || !strings.Contains(err.Error(), "not-mounted") {
		t.Fatalf("the server's own reload with a missing include: %v, want an error that names it", err)
	} else {
		t.Logf("reload error: %v", err)
	}
	publish(t, js, "still here")
	if n := p.drops.Load(); n != 0 {
		t.Errorf("client dropped %d times by a reload that failed", n)
	}
}

// Why no accounts block may be added while the streams are in the default
// account: the reload looks fine, and the next restart leaves that account
// without JetStream.
func TestServerNamedAccountTakesJetStreamFromDefaultAccountAtRestart(t *testing.T) {
	t.Parallel()
	cs := newConfServer(t)
	cs.start()
	p := dialPeer(t, cs)
	js := newJS(t, p.Conn)
	addStream(t, js, 1)
	publish(t, js, "kept")

	streamErr := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := js.Stream(ctx, "S")
		return err
	}
	restart := func() {
		cs.stop()
		cs.start()
		waitUntil(t, 10*time.Second, p.IsConnected, "reconnect after the restart")
	}

	cs.write("nats-config/nats.conf", cs.mainConf("accounts { OTHER { jetstream: enabled } }\n"))
	cs.reload()
	if err := streamErr(); err != nil {
		t.Errorf("after the reload the stream is already gone: %v", err)
	}

	restart()
	err := streamErr()
	if err == nil {
		t.Fatal("the default account still has its stream after a restart: the brief's trap (section 3) no longer holds at this server version")
	}
	if !errors.Is(err, jetstream.ErrJetStreamNotEnabledForAccount) {
		t.Errorf("after the restart: %v, want JetStream not enabled for the account", err)
	}

	cs.write("nats-config/nats.conf", cs.mainConf(""))
	restart()
	if err := streamErr(); err != nil {
		t.Errorf("without the accounts block the stream does not come back: %v", err)
	}
}

// A login without _INBOX.> cannot listen to another login's replies, and a pull
// consumer works on a login's own reply prefix.
func TestServerLoginCannotReadAnothersReplies(t *testing.T) {
	t.Parallel()
	cs := newConfServer(t)
	cs.write("nats-auth/auth.conf", users(map[string]string{
		"svc-a": `, permissions: { publish: [ "s.>", "$JS.API.>", "$JS.ACK.>" ], subscribe: [ "_INBOX_svc-a.>" ] }`,
		"svc-b": `, permissions: { publish: [ "s.>" ], subscribe: [ "_INBOX_svc-b.>" ] }`,
	}, [2]string{"svc-a", "pw-a"}, [2]string{"svc-b", "pw-b"}, [2]string{"snoop", "pw-s"}))
	cs.start()

	a := dialPeer(t, cs, nats.UserInfo("svc-a", "pw-a"), nats.CustomInboxPrefix("_INBOX_svc-a"))
	b := dialPeer(t, cs, nats.UserInfo("svc-b", "pw-b"), nats.CustomInboxPrefix("_INBOX_svc-b"))
	snoop := dialPeer(t, cs, nats.UserInfo("snoop", "pw-s"))

	listen := func(p *peer, subject string) *nats.Subscription {
		sub, err := p.SubscribeSync(subject)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		return sub
	}
	refusedDefault := listen(b, "_INBOX.>")
	refusedOther := listen(b, "_INBOX_svc-a.>")
	unlimited := listen(snoop, "_INBOX_svc-a.>") // the controls: replies do pass here
	unlimitedDefault := listen(snoop, "_INBOX.>")
	if err := errors.Join(snoop.Publish("_INBOX.probe", []byte("reply")), snoop.Flush()); err != nil {
		t.Fatal(err)
	}
	if _, err := unlimitedDefault.NextMsg(5 * time.Second); err != nil {
		t.Errorf("the control login did not see a reply under _INBOX: %v", err)
	}

	js := newJS(t, a.Conn)
	addStream(t, js, 1)
	got := consume(t, js, "d", 1)
	publish(t, js, "private")
	waitUntil(t, 5*time.Second, func() bool { return got.has("private") }, "a pull on the login's own prefix")

	waitUntil(t, 5*time.Second, func() bool {
		m, err := unlimited.NextMsg(100 * time.Millisecond)
		return err == nil && string(m.Data) == "private"
	}, "the control login to see the pulled message among the replies")
	for name, sub := range map[string]*nats.Subscription{"_INBOX.>": refusedDefault, "_INBOX_svc-a.>": refusedOther} {
		if m, err := sub.NextMsg(100 * time.Millisecond); err == nil {
			t.Errorf("svc-b received %q through %s", m.Data, name)
		}
		line := cs.log.matching("[ERR]", "Subscription Violation", fmt.Sprintf("%q", name))
		if len(line) == 0 {
			t.Errorf("no log line for the refused subscription to %s", name)
			continue
		}
		t.Logf("refusal line: %s", line[0])
	}

	if err := b.Publish("$JS.API.STREAM.INFO.S", nil); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, func() bool {
		return len(cs.log.matching("[ERR]", "Publish Violation", "$JS.API.STREAM.INFO.S")) > 0
	}, "a log line for the refused publish")
	t.Logf("refusal line: %s", cs.log.matching("[ERR]", "Publish Violation")[0])
}
