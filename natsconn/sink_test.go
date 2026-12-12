package natsconn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

// testMsg is a Message.
type testMsg struct {
	subject string
	data    string
}

func (m testMsg) Subject() string { return m.subject }
func (m testMsg) Data() []byte    { return []byte(m.data) }

var (
	errDown    = errors.New("connection reset")
	errRefused = errors.New("value out of range")
)

// keyStore keeps items by key as a table with ON CONFLICT DO NOTHING does:
// a write is one transaction, a key already stored adds nothing.
type keyStore struct {
	rows   map[string]int // key -> order of first insert
	calls  int
	writes [][]string
	// failAt fails these write calls (1-based) with errDown.
	failAt map[int]bool
	// refuse is a key the store refuses permanently.
	refuse string
}

func newKeyStore() *keyStore { return &keyStore{rows: map[string]int{}, failAt: map[int]bool{}} }

func (k *keyStore) write(_ context.Context, items []string) error {
	k.calls++
	if k.failAt[k.calls] {
		return errDown
	}
	for _, it := range items {
		if it == k.refuse {
			return errRefused
		}
	}
	k.writes = append(k.writes, append([]string(nil), items...))
	for _, it := range items {
		if _, ok := k.rows[it]; !ok {
			k.rows[it] = len(k.rows)
		}
	}
	return nil
}

func (k *keyStore) keys() []string {
	out := make([]string, 0, len(k.rows))
	for key := range k.rows {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

// Messages for the sink tests: subject "rows" carries comma-separated keys,
// "close" names a group (the key prefix before "-") whose items must all be
// stored, "bad" is undecodable.
func decodeTest(msg Message, dst []string) ([]string, Decoded) {
	switch msg.Subject() {
	case "rows":
		return append(dst, strings.Split(string(msg.Data()), ",")...), Items()
	case "bad":
		return dst, Final(Terminated("decode", errors.New("bad json")))
	case "skip":
		return dst, Final(Skipped("version", nil))
	default:
		return dst, Final(Terminated("subject", nil))
	}
}

func newTestSink(t *testing.T, st *keyStore, mutate func(*SinkConfig[string])) *Sink[string] {
	t.Helper()
	cfg := SinkConfig[string]{
		Name:      "test",
		Decode:    decodeTest,
		Write:     st.write,
		Permanent: func(err error) bool { return errors.Is(err, errRefused) },
		Logger:    discardLogger(),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	s, err := NewSink(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func kinds(outs []Outcome) []OutcomeKind {
	k := make([]OutcomeKind, len(outs))
	for i, o := range outs {
		k[i] = o.Kind()
	}
	return k
}

func TestSinkWritesABatchInOneTransaction(t *testing.T) {
	st := newKeyStore()
	s := newTestSink(t, st, nil)
	got := s.Handle(context.Background(), []Message{
		testMsg{"rows", "a-1,a-2"}, testMsg{"bad", "{"}, testMsg{"rows", "b-1"}, testMsg{"skip", ""},
	})
	want := []OutcomeKind{OutcomeWritten, OutcomeTerminated, OutcomeWritten, OutcomeSkipped}
	if !slices.Equal(kinds(got), want) {
		t.Fatalf("outcomes %v, want %v", got, want)
	}
	if st.calls != 1 || !slices.Equal(st.keys(), []string{"a-1", "a-2", "b-1"}) {
		t.Fatalf("%d writes, stored %v", st.calls, st.keys())
	}
	if got[1].Reason() != "decode" {
		t.Fatalf("terminated with reason %q", got[1].Reason())
	}
}

func TestSinkSplitsDownToTheRefusedMessage(t *testing.T) {
	st := newKeyStore()
	st.refuse = "c-1"
	var refused []string
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.Refused = func(msg Message, items []string, err error) Outcome {
			refused = append(refused, items...)
			return Terminated("rejected", err)
		}
	})
	in := []Message{testMsg{"rows", "a-1"}, testMsg{"rows", "b-1"}, testMsg{"rows", "c-1,c-2"}, testMsg{"rows", "d-1"}}
	got := s.Handle(context.Background(), in)
	want := []OutcomeKind{OutcomeWritten, OutcomeWritten, OutcomeTerminated, OutcomeWritten}
	if !slices.Equal(kinds(got), want) {
		t.Fatalf("outcomes %v, want %v", got, want)
	}
	if !errors.Is(got[2].Err(), errRefused) || !slices.Equal(refused, []string{"c-1", "c-2"}) {
		t.Fatalf("refused %v with %v", refused, got[2].Err())
	}
	if !slices.Equal(st.keys(), []string{"a-1", "b-1", "d-1"}) {
		t.Fatalf("stored %v", st.keys())
	}
	// All four, then [a b] and [c d], then [c] and [d]: five transactions, not one per message after the first.
	if st.calls != 5 {
		t.Fatalf("%d write calls, want 5", st.calls)
	}
}

func TestSinkRetriesWhatATransientFailureLeftUnwritten(t *testing.T) {
	st := newKeyStore()
	st.refuse = "a-1"
	st.failAt[3] = true // [a b c] refused, [a] refused alone, then [b c] fails
	var retried []string
	var applied bool
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.RetryDelay = 7 * time.Second
		c.Decode = func(msg Message, dst []string) ([]string, Decoded) {
			if msg.Subject() == "close" {
				return dst, Later(func(context.Context) Outcome { applied = true; return Written() })
			}
			return decodeTest(msg, dst)
		}
		c.OnRetry = func(msg Message, items []string, err error) {
			retried = append(retried, items...)
		}
	})
	in := []Message{testMsg{"rows", "a-1"}, testMsg{"rows", "b-1"}, testMsg{"close", "a"}, testMsg{"rows", "c-1"}, testMsg{"bad", ""}}
	got := s.Handle(context.Background(), in)
	want := []OutcomeKind{OutcomeTerminated, OutcomeRetry, OutcomeRetry, OutcomeRetry, OutcomeTerminated}
	if !slices.Equal(kinds(got), want) {
		t.Fatalf("outcomes %v, want %v", got, want)
	}
	if applied {
		t.Fatal("a Later message was applied after a transient failure")
	}
	if got[1].Delay() != 7*time.Second || !errors.Is(got[1].Err(), errDown) {
		t.Fatalf("retry %v", got[1])
	}
	if !slices.Equal(retried, []string{"b-1", "c-1"}) {
		t.Fatalf("OnRetry told of %v", retried)
	}
}

func TestSinkAppliesLaterMessagesAfterTheWriteInOrder(t *testing.T) {
	st := newKeyStore()
	var seen []string
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.Decode = func(msg Message, dst []string) ([]string, Decoded) {
			if msg.Subject() == "close" {
				group := string(msg.Data())
				return dst, Later(func(context.Context) Outcome {
					seen = append(seen, fmt.Sprintf("%s:%d", group, len(st.rows)))
					return Written()
				})
			}
			return decodeTest(msg, dst)
		}
	})
	got := s.Handle(context.Background(), []Message{testMsg{"close", "x"}, testMsg{"rows", "a-1"}, testMsg{"close", "y"}, testMsg{"rows", "b-1"}})
	if !slices.Equal(kinds(got), []OutcomeKind{OutcomeWritten, OutcomeWritten, OutcomeWritten, OutcomeWritten}) {
		t.Fatalf("outcomes %v", got)
	}
	if !slices.Equal(seen, []string{"x:2", "y:2"}) {
		t.Fatalf("Later messages saw %v, want both after both rows, in delivery order", seen)
	}
}

func TestSinkWritesInOrder(t *testing.T) {
	st := newKeyStore()
	st.refuse = "c"
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.Order = func(a, b string) bool { return a < b }
	})
	got := s.Handle(context.Background(), []Message{testMsg{"rows", "d"}, testMsg{"rows", "b"}, testMsg{"rows", "c"}, testMsg{"rows", "a"}})
	if !slices.Equal(kinds(got), []OutcomeKind{OutcomeWritten, OutcomeWritten, OutcomeTerminated, OutcomeWritten}) {
		t.Fatalf("outcomes %v (outcomes stay at their message's index)", got)
	}
	// [a b c d] refused, [a b] written, [c d] refused, [c] refused, [d] written.
	want := [][]string{{"a", "b"}, {"d"}}
	if len(st.writes) != len(want) || !slices.Equal(st.writes[0], want[0]) || !slices.Equal(st.writes[1], want[1]) {
		t.Fatalf("writes %v, want %v", st.writes, want)
	}
}

func TestSinkBoundsTheItemsItHolds(t *testing.T) {
	st := newKeyStore()
	most := 0
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.MaxItems, c.MaxItemsPerMessage = 5, 3
		c.Write = func(ctx context.Context, items []string) error {
			most = max(most, len(items))
			return st.write(ctx, items)
		}
	})
	got := s.Handle(context.Background(), []Message{
		testMsg{"rows", "a,b,c"}, testMsg{"rows", "d"}, testMsg{"rows", "e,f"}, testMsg{"rows", "g,h,i,j"}, testMsg{"rows", "k"},
	})
	want := []OutcomeKind{OutcomeWritten, OutcomeWritten, OutcomeWritten, OutcomeTerminated, OutcomeWritten}
	if !slices.Equal(kinds(got), want) || got[3].Reason() != "too_many_items" {
		t.Fatalf("outcomes %v, want %v with the 4-item message terminated", got, want)
	}
	if most > 5 || st.calls != 3 {
		t.Fatalf("largest write %d items in %d calls, want at most 5 in 3 ([a b c d], [e f], [k])", most, st.calls)
	}
	if !slices.Equal(st.keys(), []string{"a", "b", "c", "d", "e", "f", "k"}) {
		t.Fatalf("stored %v", st.keys())
	}
}

func TestSinkFailureBeforeDecodingRetriesTheRest(t *testing.T) {
	st := newKeyStore()
	st.failAt[1] = true
	var told []string
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.MaxItems, c.MaxItemsPerMessage = 2, 2
		c.OnRetry = func(msg Message, items []string, err error) {
			told = append(told, fmt.Sprintf("%s:%s:%d", msg.Subject(), msg.Data(), len(items)))
		}
	})
	got := s.Handle(context.Background(), []Message{testMsg{"rows", "a,b"}, testMsg{"rows", "c"}, testMsg{"bad", "x"}})
	if !slices.Equal(kinds(got), []OutcomeKind{OutcomeRetry, OutcomeRetry, OutcomeRetry}) {
		t.Fatalf("outcomes %v: messages after the failed write are retried undecoded", got)
	}
	if !slices.Equal(told, []string{"rows:a,b:2", "rows:c:0", "bad:x:0"}) {
		t.Fatalf("OnRetry told %v", told)
	}
}

func TestSinkDropsItemsAppendedWithoutItems(t *testing.T) {
	st := newKeyStore()
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.Decode = func(msg Message, dst []string) ([]string, Decoded) {
			if msg.Subject() == "half" {
				return append(dst, "half-1"), Final(Terminated("bad_date", nil))
			}
			if msg.Subject() == "none" {
				return append(dst, "none-1"), Decoded{}
			}
			return decodeTest(msg, dst)
		}
	})
	got := s.Handle(context.Background(), []Message{testMsg{"rows", "a"}, testMsg{"half", ""}, testMsg{"none", ""}, testMsg{"rows", "b"}})
	// Items with a decision that does not write them, or no decision, leave
	// the message unset: it is retried, never settled with its items dropped.
	if !slices.Equal(kinds(got), []OutcomeKind{OutcomeWritten, OutcomeUnset, OutcomeUnset, OutcomeWritten}) {
		t.Fatalf("outcomes %v", got)
	}
	if !slices.Equal(st.keys(), []string{"a", "b"}) {
		t.Fatalf("stored %v", st.keys())
	}
}

func TestNewSinkRefusesBadConfig(t *testing.T) {
	ok := SinkConfig[string]{Decode: decodeTest, Write: newKeyStore().write}
	for name, mutate := range map[string]func(*SinkConfig[string]){
		"no decode":          func(c *SinkConfig[string]) { c.Decode = nil },
		"no write":           func(c *SinkConfig[string]) { c.Write = nil },
		"max items alone":    func(c *SinkConfig[string]) { c.MaxItems = 5 },
		"per message alone":  func(c *SinkConfig[string]) { c.MaxItemsPerMessage = 5 },
		"per message larger": func(c *SinkConfig[string]) { c.MaxItems, c.MaxItemsPerMessage = 5, 6 },
		"negative":           func(c *SinkConfig[string]) { c.MaxItems, c.MaxItemsPerMessage = -1, -1 },
		"order and bound": func(c *SinkConfig[string]) {
			c.MaxItems, c.MaxItemsPerMessage, c.Order = 5, 3, func(a, b string) bool { return a < b }
		},
	} {
		cfg := ok
		mutate(&cfg)
		if _, err := NewSink(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := NewSink(ok); err != nil {
		t.Fatal(err)
	}
}

func TestSinkRefusedCannotSettleAsWritten(t *testing.T) {
	st := newKeyStore()
	st.refuse = "b"
	for _, given := range []Outcome{Written(), Retry(time.Second, nil), {}} {
		s := newTestSink(t, st, func(c *SinkConfig[string]) {
			c.Refused = func(Message, []string, error) Outcome { return given }
		})
		got := s.Handle(context.Background(), []Message{testMsg{"rows", "a"}, testMsg{"rows", "b"}})
		if got[1].Kind() != OutcomeTerminated || !errors.Is(got[1].Err(), errRefused) {
			t.Errorf("Refused gave %v: the refused message settled as %v, want terminated", given, got[1])
		}
	}
}

func TestSinkHoldsLaterMessagesWhileAMessageComesAgain(t *testing.T) {
	for name, decision := range map[string]Decoded{
		"no decision":  {},
		"decode retry": Final(Retry(time.Second, errDown)),
		"decode unset": Final(Outcome{}),
	} {
		st := newKeyStore()
		applied := false
		s := newTestSink(t, st, func(c *SinkConfig[string]) {
			c.Decode = func(msg Message, dst []string) ([]string, Decoded) {
				switch msg.Subject() {
				case "close":
					return dst, Later(func(context.Context) Outcome { applied = true; return Written() })
				case "later":
					return dst, decision
				}
				return decodeTest(msg, dst)
			}
		})
		got := s.Handle(context.Background(), []Message{testMsg{"rows", "a"}, testMsg{"later", ""}, testMsg{"close", "a"}})
		if applied || got[2].Kind() != OutcomeRetry || got[0].Kind() != OutcomeWritten {
			t.Errorf("%s: outcomes %v, applied %v: a Later message must wait while another message of its batch comes again", name, got, applied)
		}
	}
}

func TestSinkKeepsTheBoundWhenDecodeOverruns(t *testing.T) {
	st := newKeyStore()
	most := 0
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.MaxItems, c.MaxItemsPerMessage = 3, 3
		c.Write = func(ctx context.Context, items []string) error {
			most = max(most, len(items), cap(items))
			return st.write(ctx, items)
		}
	})
	got := s.Handle(context.Background(), []Message{testMsg{"rows", "a"}, testMsg{"rows", "b,c,d,e,f"}, testMsg{"rows", "g"}})
	if !slices.Equal(kinds(got), []OutcomeKind{OutcomeWritten, OutcomeTerminated, OutcomeWritten}) {
		t.Fatalf("outcomes %v", got)
	}
	if most > 3 || !slices.Equal(st.keys(), []string{"a", "g"}) {
		t.Fatalf("largest write or capacity %d, stored %v", most, st.keys())
	}
}

func TestSinkDecodeCannotReachOtherMessagesItems(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		st := newKeyStore()
		s := newTestSink(t, st, func(c *SinkConfig[string]) {
			if bounded {
				c.MaxItems, c.MaxItemsPerMessage = 10, 3
			}
			c.Decode = func(msg Message, dst []string) ([]string, Decoded) {
				if msg.Subject() == "evil" {
					full := dst[:cap(dst)]
					for i := range full {
						full[i] = "evil"
					}
					return dst, Final(Skipped("version", nil))
				}
				return decodeTest(msg, dst)
			}
		})
		got := s.Handle(context.Background(), []Message{testMsg{"rows", "a,b"}, testMsg{"evil", ""}, testMsg{"rows", "c"}})
		if !slices.Equal(kinds(got), []OutcomeKind{OutcomeWritten, OutcomeSkipped, OutcomeWritten}) || !slices.Equal(st.keys(), []string{"a", "b", "c"}) {
			t.Fatalf("bounded %v: outcomes %v, stored %v", bounded, got, st.keys())
		}
	}
}

func TestSinkRefusalFindsTheRightMessageWhenWriteReorders(t *testing.T) {
	st := newKeyStore()
	st.refuse = "a"
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		c.Write = func(ctx context.Context, items []string) error {
			slices.Reverse(items) // a Write that changes its slice
			return st.write(ctx, items)
		}
	})
	got := s.Handle(context.Background(), []Message{testMsg{"rows", "a"}, testMsg{"rows", "b"}, testMsg{"rows", "c"}})
	if !slices.Equal(kinds(got), []OutcomeKind{OutcomeTerminated, OutcomeWritten, OutcomeWritten}) || !slices.Equal(st.keys(), []string{"b", "c"}) {
		t.Fatalf("outcomes %v, stored %v: the refusal must land on the message holding a", got, st.keys())
	}
}

// row is an item with a field a later message may leave out.
type row struct {
	Key  string `json:"key"`
	Note string `json:"note"`
}

func TestSinkDecodeNeverSeesAnEarlierDecodesSlot(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		var written []row
		cfg := SinkConfig[row]{
			Logger: discardLogger(),
			// Unmarshal into the next slot in place, as a decoder may; a
			// message that fails part way is given up with its slot written.
			Decode: func(msg Message, dst []row) ([]row, Decoded) {
				if len(dst) < cap(dst) {
					dst = dst[:len(dst)+1] // reuse the slot as it is
				} else {
					dst = append(dst, row{})
				}
				if err := json.Unmarshal(msg.Data(), &dst[len(dst)-1]); err != nil {
					return dst[:len(dst)-1], Final(Terminated("decode", err))
				}
				return dst, Items()
			},
			Write: func(_ context.Context, items []row) error { written = append(written, items...); return nil },
		}
		if bounded {
			cfg.MaxItems, cfg.MaxItemsPerMessage = 10, 1
		}
		s, err := NewSink(cfg)
		if err != nil {
			t.Fatal(err)
		}
		got := s.Handle(context.Background(), []Message{
			testMsg{"rows", `{"note":"from the bad row","key":5}`}, testMsg{"rows", `{"key":"b"}`},
		})
		if got[0].Kind() != OutcomeTerminated || got[1].Kind() != OutcomeWritten || len(written) != 1 || written[0] != (row{Key: "b"}) {
			t.Fatalf("bounded %v: outcomes %v, written %+v: the second row must not carry the first one's note", bounded, got, written)
		}
	}
}

// delivery is one delivery of a message in the generator's stream.
type delivery struct {
	msg testMsg
	n   int // which delivery of this message
}

// TestSinkGeneratorMatchesOneCleanDelivery delivers every message twice, in
// a random order, with one undecodable message, one message the store
// refuses and transient failures in the middle of batches; every retry is
// delivered again at the back of the stream until each delivery is settled.
// The stored rows must equal those of one clean delivery, every group's
// closing message must see all its rows, and no delivery may be left
// without an outcome.
func TestSinkGeneratorMatchesOneCleanDelivery(t *testing.T) {
	for seed := uint64(1); seed <= 200; seed++ {
		r := rand.New(rand.NewPCG(seed, 7))
		var msgs []testMsg
		groups := 3 + r.IntN(8)
		groupSize := map[string]int{}
		for g := 0; g < groups; g++ {
			name := fmt.Sprintf("g%d", g)
			n := 1 + r.IntN(4)
			for m := 0; m < n; m++ {
				var keys []string
				for k := 0; k < 1+r.IntN(3); k++ {
					keys = append(keys, fmt.Sprintf("%s-%d-%d", name, m, k))
				}
				groupSize[name] += len(keys)
				msgs = append(msgs, testMsg{"rows", strings.Join(keys, ",")})
			}
			msgs = append(msgs, testMsg{"close", name})
		}
		refuse := msgs[r.IntN(len(msgs))]
		for refuse.subject != "rows" {
			refuse = msgs[r.IntN(len(msgs))]
		}
		refusedKey := strings.Split(refuse.data, ",")[0]
		refusedGroup := strings.SplitN(refusedKey, "-", 2)[0]
		msgs = append(msgs, testMsg{"bad", "{"})

		clean := runGenerator(t, msgs, refusedKey, refusedGroup, groupSize, nil, 1<<20, false)
		var twice []testMsg
		twice = append(append(twice, msgs...), msgs...)
		r.Shuffle(len(twice), func(i, j int) { twice[i], twice[j] = twice[j], twice[i] })
		failAt := map[int]bool{}
		for i := 0; i < 1+r.IntN(4); i++ {
			failAt[1+r.IntN(12)] = true
		}
		got := runGenerator(t, twice, refusedKey, refusedGroup, groupSize, failAt, 1+r.IntN(9), seed%2 == 0)
		if !slices.Equal(got, clean) {
			t.Fatalf("seed %d: stored %v, one clean delivery stores %v", seed, got, clean)
		}
	}
}

// runGenerator feeds msgs through a sink in batches of batch, delivering
// every retry again at the back, and returns the keys stored.
func runGenerator(t *testing.T, msgs []testMsg, refusedKey, refusedGroup string, groupSize map[string]int, failAt map[int]bool, batch int, bounded bool) []string {
	t.Helper()
	st := newKeyStore()
	st.refuse = refusedKey
	if failAt != nil {
		st.failAt = failAt
	}
	stored := func(group string) int {
		n := 0
		for key := range st.rows {
			if strings.HasPrefix(key, group+"-") {
				n++
			}
		}
		return n
	}
	s := newTestSink(t, st, func(c *SinkConfig[string]) {
		if bounded {
			c.MaxItems, c.MaxItemsPerMessage = 6, 3
		} else {
			c.Order = func(a, b string) bool { return a < b }
		}
		c.Decode = func(msg Message, dst []string) ([]string, Decoded) {
			if msg.Subject() != "close" {
				return decodeTest(msg, dst)
			}
			group := string(msg.Data())
			return dst, Later(func(context.Context) Outcome {
				want := groupSize[group]
				if group == refusedGroup {
					want -= len(strings.Split(refuseData(msgs, refusedKey), ","))
				}
				if n := stored(group); n < want {
					return Retry(time.Second, fmt.Errorf("group %s: %d of %d rows", group, n, want))
				}
				return Written()
			})
		}
	})
	queue := make([]delivery, len(msgs))
	for i, m := range msgs {
		queue[i] = delivery{msg: m}
	}
	for rounds := 0; len(queue) > 0; rounds++ {
		if rounds > 10000 {
			t.Fatalf("not settled after %d batches; %d deliveries left", rounds, len(queue))
		}
		n := min(batch, len(queue))
		in := make([]Message, n)
		for i := range in {
			in[i] = queue[i].msg
		}
		outs := s.Handle(context.Background(), in)
		rest := queue[n:]
		for i, o := range outs {
			d := queue[i]
			switch o.Kind() {
			case OutcomeRetry:
				rest = append(rest, delivery{msg: d.msg, n: d.n + 1})
			case OutcomeUnset:
				t.Fatalf("message %v left without an outcome", d.msg)
			case OutcomeTerminated:
				if d.msg.subject != "bad" && d.msg != refuseMsg(msgs, refusedKey) {
					t.Fatalf("message %v terminated: %v", d.msg, o)
				}
			}
		}
		queue = append([]delivery(nil), rest...)
	}
	return st.keys()
}

func refuseMsg(msgs []testMsg, key string) testMsg {
	for _, m := range msgs {
		if m.subject == "rows" && strings.Split(m.data, ",")[0] == key {
			return m
		}
	}
	return testMsg{}
}

func refuseData(msgs []testMsg, key string) string { return refuseMsg(msgs, key).data }
