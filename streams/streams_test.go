package streams

import (
	"reflect"
	"strings"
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
// market-data phase 41 brief; EDGAR and EDGAR_LIVE on 2026-12-23 from
// chalupa-brain's market-data history-backfills brief, section 5). A change here changes a live stream: it is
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
		{"EDGAR", EdgarConfig(3), jetstream.StreamConfig{
			Name:       "EDGAR",
			Subjects:   []string{"edgar.>"},
			Retention:  jetstream.WorkQueuePolicy,
			MaxBytes:   256 * 1024 * 1024,
			Discard:    jetstream.DiscardNew,
			Duplicates: 2 * time.Minute,
			Replicas:   3,
		}},
		{"EDGAR_LIVE", EdgarLiveConfig(3), jetstream.StreamConfig{
			Name:       "EDGAR_LIVE",
			Subjects:   []string{"edgar_live.>"},
			Retention:  jetstream.LimitsPolicy,
			MaxAge:     7 * 24 * time.Hour,
			MaxBytes:   128 * 1024 * 1024,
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
		{SubjectEdgarStatementsFiling, "edgar.statements.filing"},
		{SubjectEdgarStatementsFiler, "edgar.statements.filer"},
		{SubjectEdgarLiveStatements, "edgar_live.statements"},
		{EdgarConsumer, "market-store-edgar"},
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

// NATS refuses a stream whose subjects overlap another's, so each stream's
// first token is its own.
func TestStreamSubjectsDoNotOverlap(t *testing.T) {
	seen := map[string]string{}
	for _, c := range []jetstream.StreamConfig{
		TokensConfig(1), MarketConfig(1), EventsConfig(1), FinraConfig(1), ListingsConfig(1),
		EventsHistoryConfig(1), EdgarConfig(1), EdgarLiveConfig(1),
	} {
		for _, subj := range c.Subjects {
			first, _, _ := strings.Cut(subj, ".")
			if strings.ContainsAny(first, "*>") {
				t.Errorf("%s takes %s: a wildcard first token overlaps other streams", c.Name, subj)
			}
			if other, ok := seen[first]; ok {
				t.Errorf("%s and %s both take %s.*", other, c.Name, first)
			}
			seen[first] = c.Name
		}
	}
}
