package natsconn

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func waitUntil(t *testing.T, within time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestConnectRequiresName(t *testing.T) {
	if _, err := Connect(nats.DefaultURL, "", discardLogger()); err == nil {
		t.Fatal("want an error for an empty name")
	}
}

func TestConnectTracksState(t *testing.T) {
	ts := startTestServer(t)
	c := connect(t, ts)
	name := t.Name()
	connected := func() float64 { return testutil.ToFloat64(connectedGauge.WithLabelValues(name)) }
	disconnects := func() float64 { return testutil.ToFloat64(disconnectsTotal.WithLabelValues(name)) }

	if !c.Connected() {
		t.Fatal("Connected() = false after connect")
	}
	waitUntil(t, time.Second, func() bool { return connected() == 1 }, "gauge 1")
	if d := disconnects(); d != 0 {
		t.Fatalf("disconnects = %v before any drop", d)
	}

	ts.stop()
	waitUntil(t, 5*time.Second, func() bool { return !c.Connected() && connected() == 0 }, "disconnected state")
	waitUntil(t, time.Second, func() bool { return disconnects() == 1 }, "one disconnect counted")

	// Reconnects keep failing while the server is away: still one disconnect.
	time.Sleep(300 * time.Millisecond)
	if d := disconnects(); d != 1 {
		t.Fatalf("disconnects = %v while reconnecting, want 1", d)
	}

	ts.start()
	waitUntil(t, 10*time.Second, func() bool { return c.Connected() && connected() == 1 }, "reconnected state")

	c.Close()
	waitUntil(t, time.Second, func() bool { return connected() == 0 }, "gauge 0 after close")
	if c.Connected() {
		t.Fatal("Connected() = true after close")
	}
}

// With the server down at start, Connect returns a connection that keeps
// trying, and connects once the server is up.
func TestConnectServerDownAtStart(t *testing.T) {
	ts := startTestServer(t)
	ts.stop()

	c, err := Connect(nats.DefaultURL, t.Name(), discardLogger(),
		nats.InProcessServer(ts), nats.ReconnectWait(50*time.Millisecond))
	if err != nil {
		t.Fatalf("Connect with the server down: %v", err)
	}
	t.Cleanup(c.Close)
	if c.Connected() {
		t.Fatal("Connected() = true with the server down")
	}
	if g := testutil.ToFloat64(connectedGauge.WithLabelValues(t.Name())); g != 0 {
		t.Fatalf("gauge = %v with the server down", g)
	}

	ts.start()
	waitUntil(t, 10*time.Second, c.Connected, "connect after the server came up")
	waitUntil(t, time.Second, func() bool {
		return testutil.ToFloat64(connectedGauge.WithLabelValues(t.Name())) == 1
	}, "gauge 1")
}

func TestConnectNeverStopsReconnecting(t *testing.T) {
	ts := startTestServer(t)
	c := connect(t, ts)
	if got := c.Opts.MaxReconnect; got >= 0 {
		t.Fatalf("MaxReconnect = %d, want negative (forever)", got)
	}
	if !c.Opts.RetryOnFailedConnect {
		t.Fatal("RetryOnFailedConnect is off")
	}
	if c.Opts.Name != t.Name() {
		t.Fatalf("Name = %q, want %q", c.Opts.Name, t.Name())
	}
}

func TestConnectedOnNil(t *testing.T) {
	var c *Conn
	if c.Connected() {
		t.Fatal("nil Conn reports connected")
	}
}

// A closed connection's late callback must not zero the gauge of the
// connection that replaced it under the same name.
func TestRetiredConnectionCannotTouchGauge(t *testing.T) {
	ts := startTestServer(t)
	name := t.Name()
	m := connMetricsFor(name)

	old, err := Connect(nats.DefaultURL, name, discardLogger(), nats.InProcessServer(ts))
	if err != nil {
		t.Fatal(err)
	}
	gaugeMu.Lock()
	oldOwner := gaugeOwners[name]
	gaugeMu.Unlock()
	old.Close()

	repl, err := Connect(nats.DefaultURL, name, discardLogger(), nats.InProcessServer(ts))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(repl.Close)
	waitUntil(t, time.Second, func() bool { return testutil.ToFloat64(m.connected) == 1 }, "gauge 1")

	oldOwner.update(old.Conn, m) // the old connection's delayed close callback
	if g := testutil.ToFloat64(m.connected); g != 1 {
		t.Fatalf("gauge = %v after a retired connection's callback, want 1", g)
	}
}

// A Connect that fails never takes the gauge from the working connection.
func TestFailedConnectKeepsGaugeOwner(t *testing.T) {
	ts := startTestServer(t)
	name := t.Name()
	m := connMetricsFor(name)

	good, err := Connect(nats.DefaultURL, name, discardLogger(), nats.InProcessServer(ts))
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, time.Second, func() bool { return testutil.ToFloat64(m.connected) == 1 }, "gauge 1")

	if _, err := Connect("not a url ::", name, discardLogger()); err == nil {
		t.Fatal("Connect with a bad URL succeeded")
	}

	good.Close()
	waitUntil(t, time.Second, func() bool { return testutil.ToFloat64(m.connected) == 0 }, "gauge 0 after the working connection closed")
}
