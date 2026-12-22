package natsconn

import (
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics register on the default registry, which telemetry.NewServer serves
// on /metrics.
var (
	connectedGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "natsconn_connected",
		Help: "1 while the named NATS connection is up, 0 otherwise.",
	}, []string{"conn"})

	loginGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "natsconn_login",
		Help: "1 if the named NATS connection sends a login, 0 if it connects without one.",
	}, []string{"conn"})

	disconnectsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "natsconn_disconnects_total",
		Help: "Times the named NATS connection was lost.",
	}, []string{"conn"})

	asyncErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "natsconn_async_errors_total",
		Help: "Asynchronous errors reported on the named NATS connection, such as slow consumers.",
	}, []string{"conn"})

	consumeErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "natsconn_consume_errors_total",
		Help: "Errors from a consume runner's message iterator, by class (timeout, transient, terminal, closed).",
	}, []string{"consumer", "class"})

	consumerRecreationsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "natsconn_consumer_recreations_total",
		Help: "Times a consume runner recreated its consumer and iterator after a terminal error.",
	}, []string{"consumer"})

	messagesSettledTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "natsconn_messages_settled_total",
		Help: "Outcomes a consume runner settled messages from, by outcome (written, skipped, retry, terminated, unset: the handler gave none); counted when the Ack, Nak or Term is sent, which the server does not confirm, and a failed call is also counted in natsconn_settle_errors_total.",
	}, []string{"consumer", "outcome"})

	settleErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "natsconn_settle_errors_total",
		Help: "Ack, Nak or Term calls that failed; the server redelivers those messages after their ack wait.",
	}, []string{"consumer"})
)

type connMetrics struct {
	connected   prometheus.Gauge
	disconnects prometheus.Counter
	asyncErrors prometheus.Counter
}

// connMetricsFor resolves the series for one connection, so each exists at
// zero from the start rather than appearing on the first event.
func connMetricsFor(name string) connMetrics {
	return connMetrics{
		connected:   connectedGauge.WithLabelValues(name),
		disconnects: disconnectsTotal.WithLabelValues(name),
		asyncErrors: asyncErrorsTotal.WithLabelValues(name),
	}
}

type runnerMetrics struct {
	errors     map[ErrorClass]prometheus.Counter
	recreation prometheus.Counter
}

func runnerMetricsFor(consumer string) runnerMetrics {
	m := runnerMetrics{
		errors:     make(map[ErrorClass]prometheus.Counter, len(allClasses)),
		recreation: consumerRecreationsTotal.WithLabelValues(consumer),
	}
	for _, c := range allClasses {
		m.errors[c] = consumeErrorsTotal.WithLabelValues(consumer, string(c))
	}
	return m
}

// The connected gauge is shared by every connection with the same name, and
// a closed connection's callbacks can still run after its replacement is up.
// A Connect claims the gauge once nats.Connect has succeeded (a failed
// Connect never takes it); updates from any other owner are dropped. The
// read of the connection state and the write happen under one lock, so a
// stale read cannot overwrite a newer one.
var (
	gaugeMu     sync.Mutex
	gaugeOwners = map[string]*gaugeOwner{}
)

type gaugeOwner struct{ name string }

func newGaugeOwner(name string) *gaugeOwner { return &gaugeOwner{name: name} }

// claim makes o the gauge's owner and sets the gauge from nc's state.
func (o *gaugeOwner) claim(nc *nats.Conn, m connMetrics) {
	gaugeMu.Lock()
	defer gaugeMu.Unlock()
	gaugeOwners[o.name] = o
	o.setLocked(nc, m)
}

func (o *gaugeOwner) update(nc *nats.Conn, m connMetrics) {
	gaugeMu.Lock()
	defer gaugeMu.Unlock()
	if gaugeOwners[o.name] != o {
		return
	}
	o.setLocked(nc, m)
}

func (o *gaugeOwner) setLocked(nc *nats.Conn, m connMetrics) {
	if nc.IsConnected() {
		m.connected.Set(1)
	} else {
		m.connected.Set(0)
	}
}
