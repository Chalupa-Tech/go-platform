package natsconn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// errUnresolved is why Later messages are retried when another message of
// their batch comes again unwritten.
var errUnresolved = errors.New("natsconn: a message of the batch comes again unwritten, so its Later messages wait")

// Message is what a Sink reads of a message. jetstream.Msg has it.
type Message interface {
	Subject() string
	Data() []byte
}

type decodedKind int

const (
	decodedUnset decodedKind = iota
	decodedItems
	decodedLater
	decodedFinal
)

// Decoded is what SinkConfig.Decode made of a message: items to write, a
// message to apply after the write, or an outcome already decided.
type Decoded struct {
	kind  decodedKind
	out   Outcome
	apply func(context.Context) Outcome
}

// Items says the message's items were appended to dst; they are written
// with the batch's other items. A message with no items is written at once.
func Items() Decoded { return Decoded{kind: decodedItems} }

// Later says the message is applied by apply once every item of the batch
// is written, in delivery order with the batch's other Later messages; its
// outcome is apply's, and each Later message is applied whatever the
// others' outcomes: they must not depend on one another. After a transient
// write failure apply is not called and the message is retried. The
// guarantee is per batch: a retried item
// can come back after its Later message, alone, so apply judges from what
// is stored (as a run counts its stored rows), never from the batch.
func Later(apply func(ctx context.Context) Outcome) Decoded {
	return Decoded{kind: decodedLater, apply: apply}
}

// Final says the message is settled with o and nothing is written, such as
// a message skipped or terminated for its data.
func Final(o Outcome) Decoded { return Decoded{kind: decodedFinal, out: o} }

// SinkConfig configures a Sink.
type SinkConfig[T any] struct {
	// Name is the sink's name in its log lines.
	Name string
	// Decode reads msg and appends its items to dst, which is empty,
	// returning dst with them and Items(); or returns dst empty with Later
	// or Final. dst is the sink's storage, capped at MaxItemsPerMessage
	// when that is set: a longer result is the message's own allocation,
	// terminated as too_many_items. A message given no decision, or items
	// with Later or Final, is left unset (retried and logged), its items
	// dropped. Required.
	Decode func(msg Message, dst []T) ([]T, Decoded)
	// Write stores items in one transaction, all or none. It must be
	// idempotent per item (an item delivered again adds nothing) and must
	// not keep items after it returns. It gets a shallow copy, so changing
	// the items' own fields (as normalising values in place) cannot
	// misdirect the halving after a refusal; anything reachable through an
	// item (pointers, maps, slices) is shared and read-only. Required.
	Write func(ctx context.Context, items []T) error
	// Permanent reports whether a Write error is one no retry can fix, such
	// as the database refusing a value. The sink then writes each half of
	// the messages, down to the message refused, which Refused settles.
	// Nil: every error is transient.
	Permanent func(error) bool
	// Refused is the outcome of a message whose items the database refuses
	// alone: terminated or skipped (any other outcome is taken as
	// terminated, as no retry can store it). Callbacks get items read-only.
	// Nil: Terminated("rejected", err).
	Refused func(msg Message, items []T, err error) Outcome
	// Order, optional, writes the batch's item messages in this order of
	// their first item (stable): when the halves of a refused write commit
	// in turn, earlier items still go first. It copies the items, so it
	// cannot be combined with MaxItems.
	Order func(a, b T) bool
	// MaxItems, optional, is the most decoded items held at once: before
	// decoding a message the sink writes what it holds if
	// MaxItemsPerMessage more might not fit. A message with more than
	// MaxItemsPerMessage items is terminated as "too_many_items". Both
	// are set, or neither.
	MaxItems           int
	MaxItemsPerMessage int
	// OnRetry, optional, is told of each item message retried after a
	// transient Write error, with its items; a message not yet decoded when
	// the write failed has nil items, whatever it would have decoded to.
	OnRetry func(msg Message, items []T, err error)
	// RetryDelay is the delay of a retry after a transient Write error.
	// Default DefaultRetryDelay.
	RetryDelay time.Duration
	// Timeout, optional, bounds one ProcessBatch call.
	Timeout time.Duration
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// Sink settles a batch of messages whose items are written together, in as
// few transactions as the database allows. Its ProcessBatch is a
// RunnerConfig.ProcessBatch.
//
// For a batch it decodes each message in delivery order (Decode), writes
// the items in one transaction (Write), and, when the database refuses the
// transaction for one message's data (Permanent), writes each half down to
// that message, which alone is refused (Refused). After a transient error
// every message not yet written is retried, and no Later message is
// applied, so a message that judges others' items never judges them while
// one is retried; the same holds when Decode left a message to come again.
// Then the Later messages are applied in order.
//
// A Sink is used by one goroutine at a time (the runner calls ProcessBatch
// serially).
type Sink[T any] struct {
	cfg SinkConfig[T]
	log *slog.Logger
}

// NewSink checks cfg and returns its Sink.
func NewSink[T any](cfg SinkConfig[T]) (*Sink[T], error) {
	if cfg.Decode == nil || cfg.Write == nil {
		return nil, errors.New("natsconn: SinkConfig needs Decode and Write")
	}
	if cfg.MaxItems < 0 || cfg.MaxItemsPerMessage < 0 || (cfg.MaxItems > 0) != (cfg.MaxItemsPerMessage > 0) ||
		cfg.MaxItemsPerMessage > cfg.MaxItems {
		return nil, fmt.Errorf("natsconn: SinkConfig MaxItems %d and MaxItemsPerMessage %d: set both, with the second at most the first",
			cfg.MaxItems, cfg.MaxItemsPerMessage)
	}
	if cfg.Order != nil && cfg.MaxItems > 0 {
		return nil, errors.New("natsconn: SinkConfig Order orders a whole batch and copies its items, so it cannot be combined with MaxItems")
	}
	if cfg.Permanent == nil {
		cfg.Permanent = func(error) bool { return false }
	}
	if cfg.Refused == nil {
		cfg.Refused = func(_ Message, _ []T, err error) Outcome { return Terminated("rejected", err) }
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = DefaultRetryDelay
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	log := cfg.Logger
	if cfg.Name != "" {
		log = log.With("sink", cfg.Name)
	}
	return &Sink[T]{cfg: cfg, log: log}, nil
}

// ProcessBatch handles msgs and returns one outcome each; see Sink.
func (s *Sink[T]) ProcessBatch(ctx context.Context, msgs []jetstream.Msg) []Outcome {
	if s.cfg.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.Timeout)
		defer cancel()
	}
	in := make([]Message, len(msgs))
	for i, m := range msgs {
		in[i] = m
	}
	return s.Handle(ctx, in)
}

// span is one item message: its index in the batch and where its items lie
// in the buffer.
type span struct {
	at         int
	start, end int
}

type later struct {
	at    int
	apply func(context.Context) Outcome
}

// Handle is ProcessBatch over Messages, without the Timeout.
func (s *Sink[T]) Handle(ctx context.Context, msgs []Message) []Outcome {
	out := make([]Outcome, len(msgs))
	var buf []T
	if s.cfg.MaxItems > 0 {
		buf = make([]T, 0, s.cfg.MaxItems)
	}
	var spans []span
	var laters []later
	var failed error

	flush := func() error {
		err := s.write(ctx, buf, spans, out, msgs)
		clear(buf) // drop references held by written items
		buf, spans = buf[:0], spans[:0]
		return err
	}

	// unresolved: a message of the batch will come again without its items
	// written (Decode left it unset or retried it), so it may hold items a
	// Later message would judge; no Later message is applied.
	unresolved := false
	for i, m := range msgs {
		if s.cfg.MaxItems > 0 && len(spans) > 0 && len(buf)+s.cfg.MaxItemsPerMessage > s.cfg.MaxItems {
			if failed = flush(); failed != nil {
				for j := i; j < len(msgs); j++ {
					out[j] = Retry(s.cfg.RetryDelay, failed)
					if s.cfg.OnRetry != nil {
						s.cfg.OnRetry(msgs[j], nil, failed)
					}
				}
				break
			}
		}
		start := len(buf)
		// Decode appends into sink-owned storage it cannot reach behind:
		// an empty slice at the end of the buffer, capped at the message
		// limit, so it can neither change another message's items nor grow
		// the buffer past the bound.
		// Unbounded, room has no capacity: Decode allocates and the sink
		// copies, so no decode sees a slot an earlier one wrote. Bounded,
		// the slots no item was accepted into are cleared after every
		// decision (end of the loop).
		room := buf[start:start:start]
		if s.cfg.MaxItems > 0 {
			room = buf[start:start:min(cap(buf), start+s.cfg.MaxItemsPerMessage)]
		}
		got, d := s.cfg.Decode(m, room)
		appended := len(got)
		inPlace := appended > 0 && cap(room) > 0 && &got[0] == &room[:1][0]
		// keep adds the message's items to the buffer; drop discards them.
		keep := func() {
			if inPlace {
				buf = buf[:start+appended]
			} else {
				buf = append(buf, got...)
			}
		}
		drop := func() {
			clear(room[:cap(room)])
			if !inPlace {
				clear(got)
			}
		}
		switch {
		case d.kind == decodedItems && s.cfg.MaxItems > 0 && appended > s.cfg.MaxItemsPerMessage:
			drop()
			out[i] = Terminated("too_many_items", fmt.Errorf("%d items in one message, at most %d", appended, s.cfg.MaxItemsPerMessage))
		case d.kind == decodedItems:
			keep()
			spans = append(spans, span{at: i, start: start, end: len(buf)})
		case appended > 0 || d.kind == decodedUnset:
			// Items with a decision that does not write them, or no decision:
			// the message stays unset, so it is retried and logged.
			drop()
			unresolved = true
			s.log.Error("decode gave a message no decision, or items it does not write; the message is retried", "subject", m.Subject())
		case d.kind == decodedLater:
			laters = append(laters, later{at: i, apply: d.apply})
		default: // decodedFinal
			out[i] = d.out
			if k := d.out.Kind(); k == OutcomeRetry || k == OutcomeUnset {
				unresolved = true
			}
		}
		// Clear the slots of room that hold no accepted item, so a value a
		// decode left there (a row it gave up on) cannot reach the next
		// message's items.
		if accepted := len(buf) - start; accepted < cap(room) {
			clear(room[accepted:cap(room)])
		}
	}
	if failed == nil {
		failed = flush()
	}
	if failed != nil {
		s.log.Error("writing a batch failed; its unwritten messages are retried", "messages", len(msgs), "retry_in", s.cfg.RetryDelay, "error", failed)
		for _, l := range laters {
			out[l.at] = Retry(s.cfg.RetryDelay, failed)
		}
		return out
	}
	if unresolved {
		for _, l := range laters {
			out[l.at] = Retry(s.cfg.RetryDelay, errUnresolved)
		}
		return out
	}
	for _, l := range laters {
		out[l.at] = l.apply(ctx)
	}
	return out
}

// write writes the items of spans, in Order if set. On a transient error the
// spans not written are retried and told to OnRetry, and the error returned.
func (s *Sink[T]) write(ctx context.Context, buf []T, spans []span, out []Outcome, msgs []Message) error {
	if len(spans) == 0 {
		return nil
	}
	items := buf
	if s.cfg.Order != nil {
		items, spans = s.ordered(buf, spans)
		defer clear(items)
	}
	settled := make([]bool, len(spans))
	// Write gets a copy in scratch: whatever it does to its slice (the
	// stores normalise values in place), the halving after a refusal reads
	// the sink's own items, so a refusal lands on the message that holds
	// the refused item.
	scratch := make([]T, 0, len(items))
	defer clear(scratch[:cap(scratch)])
	err := s.writeSpans(ctx, items, scratch, spans, settled, out, msgs)
	if err != nil {
		for j, sp := range spans {
			if settled[j] {
				continue
			}
			out[sp.at] = Retry(s.cfg.RetryDelay, err)
			if s.cfg.OnRetry != nil {
				s.cfg.OnRetry(msgs[sp.at], items[sp.start:sp.end:sp.end], err)
			}
		}
	}
	return err
}

// ordered copies the items of spans into a new buffer in Order of each
// span's first item (spans with no items first) and returns it with the
// spans that describe it.
func (s *Sink[T]) ordered(buf []T, spans []span) ([]T, []span) {
	sorted := append([]span(nil), spans...)
	sort.SliceStable(sorted, func(a, b int) bool {
		x, y := sorted[a], sorted[b]
		if x.start == x.end || y.start == y.end {
			return x.start == x.end && y.start != y.end
		}
		return s.cfg.Order(buf[x.start], buf[y.start])
	})
	items := make([]T, 0, len(buf))
	for k, sp := range sorted {
		start := len(items)
		items = append(items, buf[sp.start:sp.end]...)
		sorted[k] = span{at: sp.at, start: start, end: len(items)}
	}
	return items, sorted
}

// writeSpans writes the items of spans (which lie end to end in items) in
// one transaction; when the database refuses them for one message's data it
// writes each half, down to the message it refuses. settled[j] is set once
// span j is written or refused. An error is a transient failure.
func (s *Sink[T]) writeSpans(ctx context.Context, items, scratch []T, spans []span, settled []bool, out []Outcome, msgs []Message) error {
	if len(spans) == 0 {
		return nil
	}
	first, last := spans[0].start, spans[len(spans)-1].end
	var err error
	if last > first {
		part := append(scratch[:0], items[first:last]...)
		err = s.cfg.Write(ctx, part[:len(part):len(part)])
	}
	if err == nil {
		for j, sp := range spans {
			out[sp.at] = Written()
			settled[j] = true
		}
		return nil
	}
	if !s.cfg.Permanent(err) {
		return err
	}
	if len(spans) == 1 {
		sp := spans[0]
		o := s.cfg.Refused(msgs[sp.at], items[sp.start:sp.end:sp.end], err)
		if k := o.Kind(); k != OutcomeTerminated && k != OutcomeSkipped {
			// Nothing of the message was stored and no retry can store it.
			s.log.Error("Refused gave a refused message a outcome that is neither terminated nor skipped; it is terminated", "outcome", k.String())
			o = Terminated("rejected", err)
		}
		out[sp.at] = o
		settled[0] = true
		return nil
	}
	mid := len(spans) / 2
	if err := s.writeSpans(ctx, items, scratch, spans[:mid], settled[:mid], out, msgs); err != nil {
		return err
	}
	return s.writeSpans(ctx, items, scratch, spans[mid:], settled[mid:], out, msgs)
}
