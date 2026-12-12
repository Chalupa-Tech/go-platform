package natsconn

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
)

// DefaultRetryDelay is the delay of a Retry given none, and of a message
// whose handler gave it no outcome.
const DefaultRetryDelay = 5 * time.Second

// maxTermReason bounds the reason sent with a Term, which the server
// copies into its advisory.
const maxTermReason = 64

// OutcomeKind is what happened to a message.
type OutcomeKind int

const (
	// OutcomeUnset is the zero Outcome: the handler said nothing. It is
	// never taken for success: the message is retried after
	// DefaultRetryDelay, and the gap is logged and counted.
	OutcomeUnset OutcomeKind = iota
	// OutcomeWritten: the message was stored (or was already). Acked.
	OutcomeWritten
	// OutcomeSkipped: the message was handled and deliberately not stored.
	// Acked.
	OutcomeSkipped
	// OutcomeRetry: the message could not be handled now. Nakked with a
	// delay, so it is delivered again.
	OutcomeRetry
	// OutcomeTerminated: the message can never succeed. Terminated, so it
	// is not delivered again and the server publishes a MSG_TERMINATED
	// advisory carrying the reason.
	OutcomeTerminated
)

var allOutcomeKinds = []OutcomeKind{OutcomeUnset, OutcomeWritten, OutcomeSkipped, OutcomeRetry, OutcomeTerminated}

func (k OutcomeKind) String() string {
	switch k {
	case OutcomeWritten:
		return "written"
	case OutcomeSkipped:
		return "skipped"
	case OutcomeRetry:
		return "retry"
	case OutcomeTerminated:
		return "terminated"
	default:
		return "unset"
	}
}

// Outcome is what a handler decided for one message; the runner settles the
// message from it (see RunnerConfig.Process and ProcessBatch). The zero
// Outcome is unset, not success.
type Outcome struct {
	kind   OutcomeKind
	reason string
	delay  time.Duration
	err    error
}

// Written is the outcome of a message that is stored, or was stored before.
func Written() Outcome { return Outcome{kind: OutcomeWritten} }

// Skipped is the outcome of a message handled and deliberately not stored,
// such as a version this consumer does not take. reason is a short,
// low-cardinality word; err, if any, says why.
func Skipped(reason string, err error) Outcome {
	return Outcome{kind: OutcomeSkipped, reason: reason, err: err}
}

// Retry is the outcome of a message to deliver again after delay (at most
// DefaultRetryDelay when delay is not positive) because of err.
func Retry(delay time.Duration, err error) Outcome {
	if delay <= 0 {
		delay = DefaultRetryDelay
	}
	return Outcome{kind: OutcomeRetry, delay: delay, err: err}
}

// Terminated is the outcome of a message that can never succeed: bad data,
// or data the database refuses. reason is a short, low-cardinality word
// (lower-case letters, digits, underscores), which the server's advisory
// carries; any other reason is sent as "terminated".
func Terminated(reason string, err error) Outcome {
	return Outcome{kind: OutcomeTerminated, reason: reason, err: err}
}

// Kind says what happened.
func (o Outcome) Kind() OutcomeKind { return o.kind }

// Reason is the reason of a Skipped or Terminated outcome.
func (o Outcome) Reason() string { return o.reason }

// Delay is the redelivery delay of a Retry.
func (o Outcome) Delay() time.Duration { return o.delay }

// Err is the error behind the outcome, if any.
func (o Outcome) Err() error { return o.err }

func (o Outcome) String() string {
	s := o.kind.String()
	if o.reason != "" {
		s += " " + o.reason
	}
	if o.kind == OutcomeRetry {
		s += " after " + o.delay.String()
	}
	if o.err != nil {
		s += ": " + o.err.Error()
	}
	return s
}

// termReason is the reason sent with a Term, which the server publishes in
// its advisory: the outcome's reason if it is a reason word (lower-case
// letters, digits and underscores, at most maxTermReason bytes), else
// "terminated". The error, and any reason that could quote the message's
// data, stays in the handler's logs.
func (o Outcome) termReason() string {
	if !reasonWord(o.reason) {
		return "terminated"
	}
	return o.reason
}

func reasonWord(s string) bool {
	if s == "" || len(s) > maxTermReason {
		return false
	}
	for _, c := range s {
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_':
		default:
			return false
		}
	}
	return true
}

// settler settles messages from outcomes for one consumer.
type settler struct {
	log     *slog.Logger
	settled map[OutcomeKind]prometheus.Counter
	errors  prometheus.Counter
}

func newSettler(consumer string, log *slog.Logger) *settler {
	s := &settler{
		log:     log,
		settled: make(map[OutcomeKind]prometheus.Counter, len(allOutcomeKinds)),
		errors:  settleErrorsTotal.WithLabelValues(consumer),
	}
	for _, k := range allOutcomeKinds {
		s.settled[k] = messagesSettledTotal.WithLabelValues(consumer, k.String())
	}
	return s
}

// settle acks, naks or terms msg as o says and counts it. A failed settle
// call is logged and counted; the server then redelivers the message after
// its ack wait.
func (s *settler) settle(msg jetstream.Msg, o Outcome) {
	s.settled[o.kind].Inc()
	var err error
	switch o.kind {
	case OutcomeWritten, OutcomeSkipped:
		err = msg.Ack()
	case OutcomeRetry:
		err = msg.NakWithDelay(o.delay)
	case OutcomeTerminated:
		err = msg.TermWithReason(o.termReason())
	default:
		s.log.Error("handler gave a message no outcome; it is retried", "subject", msg.Subject(), "retry_in", DefaultRetryDelay)
		err = msg.NakWithDelay(DefaultRetryDelay)
	}
	if err != nil {
		s.errors.Inc()
		s.log.Warn("settling a message failed; the server redelivers it after its ack wait",
			"outcome", o.kind.String(), "error", fmt.Errorf("%s: %w", o.kind, err))
	}
}

// settleBatch settles msgs from outs, index by index. A message with no
// outcome in outs is unset; extra outcomes are logged and ignored.
func (s *settler) settleBatch(msgs []jetstream.Msg, outs []Outcome) {
	if len(outs) > len(msgs) {
		s.log.Error("batch handler gave more outcomes than messages; the extra ones are ignored", "messages", len(msgs), "outcomes", len(outs))
	}
	for i, m := range msgs {
		var o Outcome
		if i < len(outs) {
			o = outs[i]
		}
		s.settle(m, o)
	}
}
