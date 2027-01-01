package natsconn

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	routeLogin   = "cluster-route"
	routeSecret  = "route-secret-one"
	routeSecret2 = "route-secret-two"
)

// freePorts finds n free loopback ports. Members reach each other over TCP, so
// these tests need to listen; a sandbox that forbids it skips them, and CI,
// where a skip would hide a missing check, fails instead.
func freePorts(t *testing.T, n int) []int {
	t.Helper()
	ports := make([]int, n)
	for i := range ports {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if errors.Is(err, syscall.EPERM) && os.Getenv("CI") == "" {
			t.Skip("listening on a local port is not permitted here; CI runs this test")
		}
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		ports[i] = l.Addr().(*net.TCPAddr).Port
	}
	return ports
}

// testCluster is three members that share one route port list.
type testCluster struct {
	t       *testing.T
	ports   []int
	members []*confServer
}

// routesConf renders cluster.conf: the members' routes, with secret in their
// URLs unless it is empty, and the login a member must send when required is set.
func (c *testCluster) routesConf(secret, required string) string {
	login := ""
	if secret != "" {
		login = routeLogin + ":" + secret + "@"
	}
	var b strings.Builder
	b.WriteString("routes = [\n")
	for _, p := range c.ports {
		fmt.Fprintf(&b, "  \"nats://%s127.0.0.1:%d\"\n", login, p)
	}
	b.WriteString("]\n")
	if required != "" {
		fmt.Fprintf(&b, "authorization { user: %q, password: %q }\n", routeLogin, required)
	}
	return b.String()
}

func clusterBlock(name string, port int) string {
	return fmt.Sprintf("server_name: %q\ncluster {\n  name: test\n  listen: \"127.0.0.1:%d\"\n  no_advertise: true\n  include ../nats-auth/cluster.conf\n}\n", name, port)
}

func startCluster(t *testing.T) *testCluster {
	t.Helper()
	ports := freePorts(t, 6)
	c := &testCluster{t: t, ports: ports[:3]}
	for i, port := range c.ports {
		m := newConfServer(t)
		m.port = ports[3+i]
		m.write("nats-config/nats.conf", m.mainConf(clusterBlock("n"+strconv.Itoa(i), port)))
		m.write("nats-auth/cluster.conf", c.routesConf("", ""))
		c.members = append(c.members, m)
	}
	for _, m := range c.members {
		m.start()
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		for i, m := range c.members {
			lines := m.log.matching()
			t.Logf("last lines of n%d:\n%s", i, strings.Join(lines[max(0, len(lines)-25):], "\n"))
		}
	})
	c.waitJoined("the first start")
	return c
}

// InProcessConn connects a client to the first member that is up.
func (c *testCluster) InProcessConn() (net.Conn, error) {
	for _, m := range c.members {
		if conn, err := m.InProcessConn(); err == nil {
			return conn, nil
		}
	}
	return nil, errors.New("no member is up")
}

func (c *testCluster) names() string { return "n0 n1 n2" }

// waitJoined waits until every member has routes to both others.
func (c *testCluster) waitJoined(when string) {
	c.t.Helper()
	for i, m := range c.members {
		waitUntil(c.t, 20*time.Second, func() bool {
			return len(memberRoutes(c.t, m.current(), c.names())) >= 2
		}, fmt.Sprintf("n%d to have both others after %s", i, when))
	}
}

// memberRoutes maps each other member's name to the start times of the routes
// to it, so a route that was dropped and made again shows as a change.
func memberRoutes(t *testing.T, srv *server.Server, names string) map[string]string {
	t.Helper()
	rz, err := srv.Routez(nil)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, r := range rz.Routes {
		if strings.Contains(names, r.RemoteName) {
			out[r.RemoteName] += fmt.Sprintf(" %d", r.Rid)
		}
	}
	return out
}

// waitCurrent waits until the stream has a leader and two current replicas,
// the check the runbook makes before the next member restarts.
func (c *testCluster) waitCurrent(js jetstream.JetStream, when string) {
	c.t.Helper()
	waitUntil(c.t, 30*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		s, err := js.Stream(ctx, "S")
		if err != nil {
			return false
		}
		ci := s.CachedInfo().Cluster
		if ci == nil || ci.Leader == "" || len(ci.Replicas) != 2 {
			return false
		}
		return ci.Replicas[0].Current && !ci.Replicas[0].Offline && ci.Replicas[1].Current && !ci.Replicas[1].Offline
	}, "three current copies "+when)
}

// stranger is a server that is none of the members and dials the first one,
// as any pod that reaches the route port could.
func (c *testCluster) stranger(name, secret string) *confServer {
	c.t.Helper()
	s := newConfServer(c.t)
	login := ""
	if secret != "" {
		login = routeLogin + ":" + secret + "@"
	}
	ports := freePorts(c.t, 2)
	s.port = ports[1]
	s.write("nats-config/nats.conf", clusterBlock(name, ports[0]))
	s.write("nats-auth/cluster.conf", fmt.Sprintf("routes = [ \"nats://%s127.0.0.1:%d\" ]\n", login, c.ports[0]))
	s.start()
	return s
}

func joined(t *testing.T, m *confServer, name string) bool {
	return len(memberRoutes(t, m.current(), name)) > 0
}

func (c *testCluster) dial(opts ...nats.Option) *peer {
	return dialPeer(c.t, c.members[0], append(opts, nats.InProcessServer(c))...)
}

// The order the cluster's members follow: their route URLs carry a login first,
// one restart at a time, and a reload then requires it. No member loses a route
// at the reload, no message is lost, and a server without the login, which could
// join and read every message before, is dropped and refused.
func TestServerRouteLoginTurnedOnByReload(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	p := c.dial()
	js := newJS(t, p.Conn)
	addStream(t, js, 3)
	got := consume(t, js, "d", 3)

	// A steady publisher for the whole test. Its message ids let it retry
	// through a restart without a duplicate.
	stop, done := make(chan struct{}), make(chan int)
	go func() {
		n := 0
		defer func() { done <- n }()
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			body := "steady-" + strconv.Itoa(n)
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err := js.Publish(ctx, "s.x", []byte(body), jetstream.WithMsgID(body))
				cancel()
				if err == nil {
					break
				}
				select {
				case <-stop:
					return
				case <-time.After(100 * time.Millisecond):
				}
			}
			n++
		}
	}()

	// Before: any server can join and read.
	outsider := c.stranger("outsider", "")
	waitUntil(t, 10*time.Second, func() bool { return joined(t, c.members[0], "outsider") }, "a stranger to join an open cluster")
	sub, err := dialPeer(t, outsider).SubscribeSync("s.>")
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, func() bool { _, err := sub.NextMsg(200 * time.Millisecond); return err == nil }, "the stranger to read a message")

	// Step 1: one member at a time restarts with the login in its route URLs.
	for i, m := range c.members {
		m.stop()
		m.write("nats-auth/cluster.conf", c.routesConf(routeSecret, ""))
		m.start()
		c.waitJoined(fmt.Sprintf("restarting n%d", i))
		c.waitCurrent(js, fmt.Sprintf("after restarting n%d", i))
	}

	// Step 2: a reload requires it, again member by member.
	before := make([]map[string]string, len(c.members))
	for i, m := range c.members {
		before[i] = memberRoutes(t, m.current(), c.names())
	}
	for i, m := range c.members {
		m.write("nats-auth/cluster.conf", c.routesConf(routeSecret, routeSecret))
		m.reload()
		c.waitCurrent(js, fmt.Sprintf("after the reload of n%d", i))
	}
	time.Sleep(2 * time.Second) // a dropped route would be back within a second
	for i, m := range c.members {
		after := memberRoutes(t, m.current(), c.names())
		if fmt.Sprint(after) != fmt.Sprint(before[i]) {
			t.Errorf("n%d routes changed over the reload: %v, then %v", i, before[i], after)
		}
	}

	// A stranger is out, stays out, and sees nothing more.
	named := func() int {
		return len(c.members[0].log.matching("[ERR]", "rid:", `authentication error - User "`+routeLogin+`"`))
	}
	if n := named(); n != 0 {
		t.Errorf("%d members' own logins were refused", n)
	}
	wrong := c.stranger("wrong", "not-the-secret")
	waitUntil(t, 10*time.Second, func() bool { return named() >= 2 }, "the wrong password to be refused again and again")
	for i, m := range c.members {
		for _, name := range []string{"outsider", "wrong"} {
			if joined(t, m, name) {
				t.Errorf("%s is joined to n%d after the login is required", name, i)
			}
		}
	}
	// Told apart from what was already on its way by its text.
	marker := "after the login is required"
	publish(t, js, marker)
	for {
		m, err := sub.NextMsg(2 * time.Second)
		if err != nil {
			break
		}
		if string(m.Data) == marker {
			t.Error("the stranger still reads")
			break
		}
	}
	refusals := c.members[0].log.matching("[ERR]", "authentication error")
	if len(refusals) == 0 {
		t.Error("no log line for a refused member")
	}
	for i, l := range refusals {
		if i < 4 {
			t.Logf("refusal line: %s", l)
		}
	}
	wrong.stop()
	outsider.stop()

	// A member that restarts afterwards joins again.
	c.members[2].stop()
	c.members[2].start()
	c.waitJoined("a restart with the login required")
	c.waitCurrent(js, "after a restart with the login required")

	for i, m := range c.members {
		if lines := m.log.matching("route-secret"); len(lines) > 0 {
			t.Errorf("n%d logged the route password: %q", i, lines[0])
		}
	}

	// Changing the password by a reload is another matter: the server drops the
	// routes of the old URLs and prints each URL, the old password included.
	// The members meet again once all three have the new one.
	old := memberRoutes(t, c.members[0].current(), c.names())
	for _, m := range c.members {
		m.write("nats-auth/cluster.conf", c.routesConf(routeSecret2, routeSecret2))
		m.reload()
	}
	c.waitJoined("a new password by reload")
	if now := memberRoutes(t, c.members[0].current(), c.names()); fmt.Sprint(now) == fmt.Sprint(old) {
		t.Errorf("a new password by reload left n0's routes as they were: %v", old)
	}
	c.waitCurrent(js, "after a new password by reload")
	leaked := 0
	for i, m := range c.members {
		n := len(m.log.matching(routeSecret))
		leaked += n
		t.Logf("n%d after a new password: %d lines hold the old one, %d the new one", i,
			n, len(m.log.matching(routeSecret2)))
	}
	if leaked == 0 {
		t.Error("no member logged the old password: the brief's warning (section 9) no longer holds at this server version")
	}

	close(stop)
	sent := <-done
	missing := func() (out []string) {
		for i := range sent {
			if body := "steady-" + strconv.Itoa(i); !got.has(body) {
				out = append(out, body)
			}
		}
		return out
	}
	// Late is not lost. One message on its way over a route that is dropped
	// comes again after the consumer's AckWait (30 s). And the whole reading can
	// stop for up to 30 s after a member restarts, until the client misses two
	// heartbeats and asks again: in 17 of 42 runs on 2.14.11, and in 3 of 84 on
	// 2.12.15 with the clients 1.53.0 and 1.55.0, so it is the server's doing
	// (chalupa-brain platform phase 180).
	began := time.Now()
	time.Sleep(time.Second)
	late := missing()
	if len(late) > 0 {
		held := stored(t, js)
		for _, body := range late {
			if !held[body] {
				t.Errorf("%s was acknowledged and is not in the stream", body)
			}
		}
		t.Logf("unread at the end, and in the stream: %d, from %s to %s", len(late), late[0], late[len(late)-1])
	}
	waitUntil(t, 45*time.Second, func() bool { return len(missing()) == 0 }, fmt.Sprintf("the late messages %v", late))
	t.Logf("published %d messages through the restarts and reloads; %d were unread at the end, the last of them read %s later; none missing", sent, len(late), time.Since(began).Round(time.Second))
	if sent < 50 {
		t.Errorf("sent %d", sent)
	}
}

// stored is the body of every message in the stream S.
func stored(t *testing.T, js jetstream.JetStream) map[string]bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s, err := js.Stream(ctx, "S")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	st := s.CachedInfo().State
	for seq := st.FirstSeq; seq <= st.LastSeq; seq++ {
		m, err := s.GetMsg(ctx, seq)
		if err != nil {
			t.Fatalf("message %d: %v", seq, err)
		}
		out[string(m.Data)] = true
	}
	return out
}

// The accounts trap in a cluster: after a reload the stream still answers, and
// it is out of service once the members have restarted.
func TestServerNamedAccountTakesJetStreamInACluster(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	js := newJS(t, c.dial().Conn)
	addStream(t, js, 3)
	c.waitCurrent(js, "at the start")
	info := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := js.Stream(ctx, "S")
		return err
	}
	set := func(extra string) {
		for i, m := range c.members {
			m.write("nats-config/nats.conf", m.mainConf(clusterBlock("n"+strconv.Itoa(i), c.ports[i])+extra))
		}
	}

	set("accounts { OTHER { jetstream: enabled } }\n")
	for _, m := range c.members {
		m.reload()
	}
	if err := info(); err != nil {
		t.Errorf("after the reload: %v", err)
	}
	for i, m := range c.members {
		m.stop()
		m.start()
		c.waitJoined("a restart with a named account")
		time.Sleep(2 * time.Second)
		t.Logf("after restarting n%d: %v", i, info())
	}
	if info() == nil {
		t.Error("the stream still answers: the brief's trap (section 3) no longer holds at this server version")
	}
	for i, m := range c.members {
		acc, err := m.current().LookupAccount(server.DEFAULT_GLOBAL_ACCOUNT)
		if err != nil {
			t.Fatal(err)
		}
		if acc.JetStreamEnabled() {
			t.Errorf("n%d still has JetStream in the default account", i)
		}
	}

	set("")
	for _, m := range c.members {
		m.stop()
		m.start()
	}
	c.waitJoined("restarting without the accounts block")
	deadline := time.Now().Add(30 * time.Second)
	err := info()
	for err != nil && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
		err = info()
	}
	if err != nil {
		t.Errorf("without the accounts block the stream does not come back: %v", err)
	}
}
