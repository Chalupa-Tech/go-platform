package streams

import (
	"reflect"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// The expected configs are written out field by field, copied from the
// service definitions on 2026-12-03 (go-schwab-auth and go-notify
// internal/.../StreamConfig, go-schwab-feed internal/feed/publisher.go,
// go-event-feed internal/publisher/publisher.go; FINRA and LISTINGS on
// 2026-12-09 from go-event-feed internal/finra/message.go and
// internal/listings/message.go; EVENTS_HISTORY on 2026-12-13 from
// go-market-store internal/consumer/events_history.go and chalupa-brain's
// market-data phase 41 brief). A change here changes a live stream: it is
// not a refactor.
func TestStreamConfigsMatchServices(t *testing.T) {
	cases := []struct {
		name string
		got  jetstream.StreamConfig
		want jetstream.StreamConfig
	}{
		{"SCHWAB_TOKENS", TokensConfig(3), jetstream.StreamConfig{
			Name:      "SCHWAB_TOKENS",
			Subjects:  []string{"schwab.token.>"},
			Retention: jetstream.WorkQueuePolicy,
			MaxAge:    6 * time.Hour,
			Replicas:  3,
		}},
		{"SCHWAB_MARKET", MarketConfig(1), jetstream.StreamConfig{
			Name:      "SCHWAB_MARKET",
			Subjects:  []string{"market.>"},
			Retention: jetstream.LimitsPolicy,
			MaxAge:    48 * time.Hour,
			MaxBytes:  512 * 1024 * 1024,
			Replicas:  1,
		}},
		{"EVENTS", EventsConfig(3), jetstream.StreamConfig{
			Name:       "EVENTS",
			Subjects:   []string{"events.>"},
			Retention:  jetstream.LimitsPolicy,
			MaxAge:     7 * 24 * time.Hour,
			MaxBytes:   512 * 1024 * 1024,
			Duplicates: 2 * time.Minute,
			Replicas:   3,
		}},
		{"FINRA", FinraConfig(3), jetstream.StreamConfig{
			Name:       "FINRA",
			Subjects:   []string{"finra.>"},
			Retention:  jetstream.WorkQueuePolicy,
			MaxBytes:   256 * 1024 * 1024,
			Discard:    jetstream.DiscardNew,
			Duplicates: 2 * time.Minute,
			Replicas:   3,
		}},
		{"LISTINGS", ListingsConfig(3), jetstream.StreamConfig{
			Name:       "LISTINGS",
			Subjects:   []string{"listings.>"},
			Retention:  jetstream.WorkQueuePolicy,
			MaxBytes:   128 * 1024 * 1024,
			Discard:    jetstream.DiscardNew,
			Duplicates: 2 * time.Minute,
			Replicas:   3,
		}},
		{"EVENTS_HISTORY", EventsHistoryConfig(3), jetstream.StreamConfig{
			Name:       "EVENTS_HISTORY",
			Subjects:   []string{"events_history.>"},
			Retention:  jetstream.WorkQueuePolicy,
			MaxBytes:   128 * 1024 * 1024,
			Discard:    jetstream.DiscardNew,
			Duplicates: 2 * time.Minute,
			Replicas:   3,
		}},
	}
	for _, c := range cases {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s:\n got  %+v\n want %+v", c.name, c.got, c.want)
		}
	}
}

func TestSubjects(t *testing.T) {
	cases := []struct{ got, want string }{
		{QuoteSubject("AAPL"), "market.quote.AAPL"},
		{HistorySubject("MSFT"), "market.history.MSFT"},
		{OptionsSubject("SPY"), "market.options.SPY"},
		{MoversSubject("$SPX"), "market.movers.$SPX"},
		{EventSubject("fred", "release"), "events.fred.release"},
		{EventsHistorySubject("sec_history", "filing"), "events_history.sec_history.filing"},
		{EventsHistoryConsumer, "market-store-events-history"},
		{Wildcard(SubjectQuote), "market.quote.>"},
		{SubjectTokenExpiring, "schwab.token.expiring"},
		{SubjectTokenRefreshed, "schwab.token.refreshed"},
		{SubjectTokenFailed, "schwab.token.failed"},
		{SubjectTokenExpired, "schwab.token.expired"},
		{SubjectAccount, "market.account"},
		{SubjectOrders, "market.orders"},
		{SubjectTransactions, "market.transactions"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("subject = %q, want %q", c.got, c.want)
		}
	}
}
