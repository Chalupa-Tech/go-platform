// Package natsconn connects a service to NATS with the settings every service
// needs, carries trace context on message headers, and runs a durable pull
// consumer that recovers from the failures seen in production.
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
// The URL may hold credentials, so logs show only the redacted server URL.
func Connect(url, name string, logger *slog.Logger, opts ...nats.Option) (*Conn, error) {
	if name == "" {
		return nil, fmt.Errorf("natsconn: connection name is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("nats_conn", name)
	m := connMetricsFor(name)

	update := func(nc *nats.Conn) {
		if nc.IsConnected() {
			m.connected.Set(1)
		} else {
			m.connected.Set(0)
		}
	}

	all := []nats.Option{
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(ReconnectWait),
		nats.RetryOnFailedConnect(true),
		nats.ConnectHandler(func(nc *nats.Conn) {
			update(nc)
			logger.Info("nats connected", "server", nc.ConnectedUrlRedacted())
		}),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			update(nc)
			m.disconnects.Inc()
			logger.Warn("nats disconnected", "error", err)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			update(nc)
			logger.Info("nats reconnected", "server", nc.ConnectedUrlRedacted())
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
		// unreachable server. nats.go errors do not include the URL.
		return nil, fmt.Errorf("natsconn: connecting %s: %w", name, err)
	}
	// The connect handler logs a successful connect, at start or later.
	update(nc)
	if !nc.IsConnected() {
		logger.Warn("nats not reachable yet, retrying in the background")
	}
	return &Conn{Conn: nc}, nil
}
