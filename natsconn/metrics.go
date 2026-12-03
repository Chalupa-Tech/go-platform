package natsconn

import (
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
