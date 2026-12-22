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
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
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
// The login comes from the directory that NATS_CREDENTIALS_DIR names, which holds
// the files username and password:
//   - unset, the connection sends no login and logs one warning;
//   - set but missing, empty or unreadable, Connect returns an error, as it does
//     when the URL or an option gives a login or a reply prefix too;
//   - the files are read again at each reconnect, so a new password needs no
//     restart; a new username does;
//   - replies arrive under _INBOX_<username> in place of _INBOX, so a login can
//     be kept from reading another's.
//
// The connection also keeps trying after the server refuses it, which nats.go
// by default does not.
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
	logger = logger.With("nats_conn", name)
	m := connMetricsFor(name)
	creds, err := loginFromEnv(logger)
	if err != nil {
		return nil, fmt.Errorf("natsconn: connecting %s: %w", name, err)
	}

	owner := newGaugeOwner(name)
	update := func(nc *nats.Conn) { owner.update(nc, m) }

	refusal := &firstRefusal{logger: logger}
	all := []nats.Option{
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(ReconnectWait),
		nats.RetryOnFailedConnect(true),
		nats.IgnoreAuthErrorAbort(),
		nats.ReconnectErrHandler(func(_ *nats.Conn, err error) { refusal.seen(err) }),
		nats.ConnectHandler(func(nc *nats.Conn) {
			refusal.done.Store(true)
			update(nc)
			logger.Info("nats connected", "server", serverAddress(nc.ConnectedUrl()))
		}),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			update(nc)
			m.disconnects.Inc()
			logger.Warn("nats disconnected", "error", creds.hide(err))
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			update(nc)
			logger.Info("nats reconnected", "server", serverAddress(nc.ConnectedUrl()))
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			update(nc)
			logger.Error("nats connection closed", "error", creds.hide(nc.LastError()))
		}),
		nats.ErrorHandler(func(nc *nats.Conn, sub *nats.Subscription, err error) {
			m.asyncErrors.Inc()
			subject := ""
			if sub != nil {
				subject = sub.Subject
			}
			logger.Warn("nats async error", "error", creds.hide(err), "subject", creds.hideIn(subject))
		}),
	}
	all = append(all, opts...)
	all = append(all, checkURLs)
	if creds != nil {
		all = append(all, creds.apply)
	}
	sendsLogin := false
	all = append(all, func(o *nats.Options) error { sendsLogin = hasLogin(o); return nil })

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
	switch {
	case creds != nil:
		loginGauge.WithLabelValues(name).Set(1)
		logger.Info("nats login read from " + CredentialsDirEnv)
	case sendsLogin:
		loginGauge.WithLabelValues(name).Set(1)
	default:
		loginGauge.WithLabelValues(name).Set(0)
		logger.Warn("nats connection sends no login: " + CredentialsDirEnv + " is not set")
	}
	if !nc.IsConnected() {
		logger.Warn("nats not connected yet, retrying in the background")
		go refusal.poll(nc)
	}
	return &Conn{Conn: nc}, nil
}

// refusalPoll is how often firstRefusal looks; nats.go keeps a refusal as the
// last error until its next attempt, ReconnectWait later.
const refusalPoll = ReconnectWait / 8

// firstRefusal says once that the server refuses the login of a connection that
// has never been up. nats.go reports that to no single place: the reconnect
// error handler hears of a refusal of the very first attempt, and nothing hears
// of one when the server was down at first, which poll looks for. The error
// handler is called for a refusal only once a connect has succeeded. With
// several servers in the URL, a dial that fails right after a refusal can still
// hide it; the server's own log and natsconn_connected show it.
type firstRefusal struct {
	logger *slog.Logger
	done   atomic.Bool // said, or no longer a first connect
}

func (f *firstRefusal) seen(err error) {
	if errors.Is(err, nats.ErrAuthorization) && f.done.CompareAndSwap(false, true) {
		// Not err: a caller's own handler may have put detail in it.
		f.logger.Warn("nats refused the login, retrying in the background")
	}
}

func (f *firstRefusal) poll(nc *nats.Conn) {
	tick := time.NewTicker(refusalPoll)
	defer tick.Stop()
	for range tick.C {
		if f.done.Load() || nc.IsConnected() || nc.IsClosed() {
			return
		}
		f.seen(nc.LastError())
	}
}
