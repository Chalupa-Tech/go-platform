// Package natsconn connects a service to NATS with the settings every service
// needs, carries trace context on message headers, and runs a durable pull
// consumer that recovers from the failures seen in production.
//
// # Why Run reads with Messages() and not Consume()
//
// Consume() keeps going when its consumer disappears and resumes if someone
// recreates it, but nothing recreates it: a deleted consumer stays deleted and
// the callback goes quiet, with the cause visible only to an error handler.
// Run must recreate the consumer, count each failure and exit after a bounded
// time, which is a sequential decision over each error. A Messages() iterator
// returns every error from Next on the runner's own goroutine, so one loop
// classes it, sleeps, recreates the consumer and enforces MaxRecovery, and the
// handler runs on that goroutine too, one message at a time, as the
// hand-written loops in go-market-store and go-notify do today.
//
// The cost of Messages() is the failure that loop had: after "consumer
// deleted" a stopped iterator returns ErrMsgIteratorClosed at once, forever
// (TestHandWrittenLoopSpinsAfterDelete reproduces it at about 10,000 calls in
// 7ms). Run never calls Next on an iterator after a terminal error, and it
// pauses after every error.
package natsconn

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
)

// ReconnectWait is the pause between reconnect attempts.
const ReconnectWait = 2 * time.Second

// Conn is a NATS connection opened by Connect.
// It embeds *nats.Conn, so everything nats.go offers is available on it;
// pass c.Conn to jetstream.New.
type Conn struct {
	*nats.Conn
}

// Connected reports whether the connection is currently up.
// It suits a readiness check: telemetry.WithReadyCheck(conn.Connected).
func (c *Conn) Connected() bool {
	return c != nil && c.Conn != nil && c.IsConnected()
}

// Connect opens a NATS connection that never gives up reconnecting.
//
// name identifies the connection to the server and labels its metrics; a
// process with several connections gives each its own name.
// The defaults are: reconnect forever, ReconnectWait between attempts, return
// at once and keep trying in the background when the server is down at start,
// and handlers that log each disconnect, reconnect, close and async error once
// and keep the natsconn_connected gauge and natsconn_disconnects_total counter
// current. opts are applied after the defaults and override them.
//
// The URL may hold a token or a password: logs show only the server's scheme
// and host, and a returned error never quotes the URL.
func Connect(url, name string, logger *slog.Logger, opts ...nats.Option) (*Conn, error) {
	if name == "" {
		return nil, fmt.Errorf("natsconn: connection name is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := checkURLs(url); err != nil {
		return nil, fmt.Errorf("natsconn: connecting %s: %w", name, err)
	}
	logger = logger.With("nats_conn", name)
	m := connMetricsFor(name)

	owner := newGaugeOwner(name)
	update := func(nc *nats.Conn) { owner.update(nc, m) }

	all := []nats.Option{
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(ReconnectWait),
		nats.RetryOnFailedConnect(true),
		nats.ConnectHandler(func(nc *nats.Conn) {
			update(nc)
			logger.Info("nats connected", "server", serverAddress(nc.ConnectedUrl()))
		}),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			update(nc)
			m.disconnects.Inc()
			logger.Warn("nats disconnected", "error", err)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			update(nc)
			logger.Info("nats reconnected", "server", serverAddress(nc.ConnectedUrl()))
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			update(nc)
			logger.Error("nats connection closed", "error", nc.LastError())
		}),
		nats.ErrorHandler(func(nc *nats.Conn, sub *nats.Subscription, err error) {
			m.asyncErrors.Inc()
			subject := ""
			if sub != nil {
				subject = sub.Subject
			}
			logger.Warn("nats async error", "error", err, "subject", subject)
		}),
	}
	all = append(all, opts...)

	nc, err := nats.Connect(url, all...)
	if err != nil {
		// Under RetryOnFailedConnect this is a configuration error, not an
		// unreachable server.
		return nil, fmt.Errorf("natsconn: connecting %s: %w", name, safeConnectError(err))
	}
	// Only now does this connection own the gauge; callbacks before this
	// point were dropped, and claim samples the current state.
	// The connect handler logs a successful connect, at start or later.
	owner.claim(nc, m)
	if !nc.IsConnected() {
		logger.Warn("nats not reachable yet, retrying in the background")
	}
	return &Conn{Conn: nc}, nil
}
