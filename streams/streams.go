// Package streams holds the JetStream stream definitions and subject names
// that services share, so each stream has one definition.
//
// A stream's configuration is re-applied with CreateOrUpdateStream by every
// service that declares it, and the last one to start wins; every service
// must therefore use the function here rather than its own copy.
//
// Payload types are not here: each service decodes the fields it needs.
package streams

import (
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// SCHWAB_TOKENS: token lifecycle events published by go-schwab-auth and
// consumed by go-notify.
const (
	Tokens       = "SCHWAB_TOKENS"
	TokensMaxAge = 6 * time.Hour
	// TokensAll matches every token subject.
	TokensAll = "schwab.token.>"

	SubjectTokenExpiring  = "schwab.token.expiring"
	SubjectTokenRefreshed = "schwab.token.refreshed"
	SubjectTokenFailed    = "schwab.token.failed"
	SubjectTokenExpired   = "schwab.token.expired"
)

// TokensConfig is the SCHWAB_TOKENS stream definition.
func TokensConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:      Tokens,
		Subjects:  []string{TokensAll},
		Retention: jetstream.WorkQueuePolicy,
		MaxAge:    TokensMaxAge,
		Replicas:  replicas,
	}
}

// SCHWAB_MARKET: market and account data published by go-schwab-feed and
// consumed by go-market-store.
const (
	Market         = "SCHWAB_MARKET"
	MarketMaxAge   = 48 * time.Hour
	MarketMaxBytes = 512 * 1024 * 1024 // 512 MiB
	// MarketAll matches every market subject.
	MarketAll = "market.>"

	// Per-symbol or per-index subjects: publish to the builder's result,
	// subscribe with Wildcard.
	SubjectQuote   = "market.quote"
	SubjectHistory = "market.history"
	SubjectOptions = "market.options"
	SubjectMovers  = "market.movers"

	// Single subjects.
	SubjectAccount      = "market.account"
	SubjectOrders       = "market.orders"
	SubjectTransactions = "market.transactions"
)

// MarketConfig is the SCHWAB_MARKET stream definition.
func MarketConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:      Market,
		Subjects:  []string{MarketAll},
		Retention: jetstream.LimitsPolicy,
		MaxAge:    MarketMaxAge,
		MaxBytes:  MarketMaxBytes,
		Replicas:  replicas,
	}
}

// QuoteSubject is market.quote.<symbol>.
func QuoteSubject(symbol string) string { return SubjectQuote + "." + symbol }

// HistorySubject is market.history.<symbol>.
func HistorySubject(symbol string) string { return SubjectHistory + "." + symbol }

// OptionsSubject is market.options.<symbol>.
func OptionsSubject(symbol string) string { return SubjectOptions + "." + symbol }

// MoversSubject is market.movers.<index>.
func MoversSubject(index string) string { return SubjectMovers + "." + index }

// EVENTS: external events published by go-event-feed.
const (
	Events           = "EVENTS"
	EventsMaxAge     = 7 * 24 * time.Hour
	EventsMaxBytes   = 512 * 1024 * 1024 // 512 MiB: about 20 days at the 25 MB a day measured on 2026-12-11, so MaxAge binds first
	EventsDuplicates = 2 * time.Minute
	// EventsAll matches every event subject.
	EventsAll = "events.>"

	SubjectEvents = "events"
)

// EventsConfig is the EVENTS stream definition.
func EventsConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:       Events,
		Subjects:   []string{EventsAll},
		Retention:  jetstream.LimitsPolicy,
		MaxAge:     EventsMaxAge,
		MaxBytes:   EventsMaxBytes,
		Duplicates: EventsDuplicates,
		Replicas:   replicas,
	}
}

// EventSubject is events.<source>.<eventType>.
func EventSubject(source, eventType string) string {
	return SubjectEvents + "." + source + "." + eventType
}

// FINRA: FINRA short-interest rows published by go-event-feed and consumed
// by go-market-store. Kept apart from EVENTS so FINRA's rows stay separable
// for a purge under its terms.
const (
	Finra           = "FINRA"
	FinraMaxBytes   = 256 * 1024 * 1024 // 256 MiB
	FinraDuplicates = 2 * time.Minute
	// FinraAll matches every FINRA subject.
	FinraAll = "finra.>"

	// SubjectFinraShortInterest carries one message per row.
	SubjectFinraShortInterest = "finra.short_interest"

	// FinraConsumer is go-market-store's durable consumer on FINRA.
	FinraConsumer = "market-store-finra"
)

// FinraConfig is the FINRA stream definition. Rows leave when the consumer
// acknowledges them (WorkQueue) and nothing ages out: go-event-feed records a
// date as published when the stream accepts its rows, so a row dropped by age
// before it was stored would leave a silent gap. With DiscardNew a full
// stream refuses publishes, so a slow consumer slows the producer instead of
// losing rows.
func FinraConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:       Finra,
		Subjects:   []string{FinraAll},
		Retention:  jetstream.WorkQueuePolicy,
		MaxBytes:   FinraMaxBytes,
		Discard:    jetstream.DiscardNew,
		Duplicates: FinraDuplicates,
		Replicas:   replicas,
	}
}

// LISTINGS: the daily snapshot of listed US securities, published by
// go-event-feed and consumed by go-market-store. Kept apart from EVENTS and
// FINRA so each source's rows stay separable under its terms.
const (
	Listings           = "LISTINGS"
	ListingsMaxBytes   = 128 * 1024 * 1024 // 128 MiB
	ListingsDuplicates = 2 * time.Minute
	// ListingsAll matches every listings subject.
	ListingsAll = "listings.>"

	// SubjectListingsRow carries one listed row of one source.
	SubjectListingsRow = "listings.row"
	// SubjectListingsRun carries the message that closes a run.
	SubjectListingsRun = "listings.run"

	// ListingsConsumer is go-market-store's durable consumer on LISTINGS.
	ListingsConsumer = "market-store-listings"
)

// ListingsConfig is the LISTINGS stream definition, with the same retention
// and discard rules as FinraConfig for the same reasons.
func ListingsConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:       Listings,
		Subjects:   []string{ListingsAll},
		Retention:  jetstream.WorkQueuePolicy,
		MaxBytes:   ListingsMaxBytes,
		Discard:    jetstream.DiscardNew,
		Duplicates: ListingsDuplicates,
		Replicas:   replicas,
	}
}

// EVENTS_HISTORY: history loads (go-event-feed's filings-history, source
// sec_history), published by go-event-feed and stored by go-market-store's
// batched durable. A load publishes here only when no live source writes its
// keys (source, source_event_id), so it can be stored in batches without
// delaying live events on EVENTS or shortening EVENTS' replay window. A load
// that republishes a live source's keys stays on EVENTS.
const (
	EventsHistory           = "EVENTS_HISTORY"
	EventsHistoryMaxBytes   = 128 * 1024 * 1024 // 128 MiB
	EventsHistoryDuplicates = 2 * time.Minute
	// EventsHistoryAll matches every history subject.
	EventsHistoryAll = "events_history.>"

	SubjectEventsHistory = "events_history"

	// EventsHistoryConsumer is go-market-store's durable consumer on
	// EVENTS_HISTORY.
	EventsHistoryConsumer = "market-store-events-history"
)

// EventsHistoryConfig is the EVENTS_HISTORY stream definition, with the same
// retention and discard rules as FinraConfig: a message leaves when the
// consumer acknowledges it, and a full stream refuses the publisher rather
// than dropping a stored message.
func EventsHistoryConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:       EventsHistory,
		Subjects:   []string{EventsHistoryAll},
		Retention:  jetstream.WorkQueuePolicy,
		MaxBytes:   EventsHistoryMaxBytes,
		Discard:    jetstream.DiscardNew,
		Duplicates: EventsHistoryDuplicates,
		Replicas:   replicas,
	}
}

// EventsHistorySubject is events_history.<source>.<eventType>.
func EventsHistorySubject(source, eventType string) string {
	return SubjectEventsHistory + "." + source + "." + eventType
}

// EDGAR: statement values from the SEC's companyfacts files, published by
// go-event-feed (statements-history, and its live path) and stored by
// go-market-store. The insider, fails-to-deliver and 13F loads are to use the
// same stream.
const (
	Edgar           = "EDGAR"
	EdgarMaxBytes   = 256 * 1024 * 1024 // 256 MiB
	EdgarDuplicates = 2 * time.Minute
	// EdgarAll matches every EDGAR subject.
	EdgarAll = "edgar.>"

	// SubjectEdgarStatementsFiling carries one filing with its facts. Every
	// message describes the fetch it belongs to, so none depends on another
	// having come first.
	SubjectEdgarStatementsFiling = "edgar.statements.filing"
	// SubjectEdgarStatementsFiler closes one filer of a fetch with the counts
	// declared for it.
	SubjectEdgarStatementsFiler = "edgar.statements.filer"

	// EdgarConsumer is go-market-store's durable consumer on EDGAR.
	EdgarConsumer = "market-store-edgar"
)

// EdgarConfig is the EDGAR stream definition, with the same retention and
// discard rules as FinraConfig for the same reasons. A work queue takes no
// second consumer of a subject: what reacts to a new filing's values reads
// EDGAR_LIVE.
func EdgarConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:       Edgar,
		Subjects:   []string{EdgarAll},
		Retention:  jetstream.WorkQueuePolicy,
		MaxBytes:   EdgarMaxBytes,
		Discard:    jetstream.DiscardNew,
		Duplicates: EdgarDuplicates,
		Replicas:   replicas,
	}
}

// EDGAR_LIVE: the statement values of filings accepted now, for any number of
// consumers that react to them. A history load never publishes here. Its
// subjects are outside EdgarAll, as two streams may not share one.
const (
	EdgarLive = "EDGAR_LIVE"
	// EdgarLiveMaxAge and EdgarLiveMaxBytes: whichever is reached first drops
	// the oldest filings. A consumer that was away longer reads what it missed
	// from the database, where every filing goes by way of EDGAR; a slow
	// consumer must not stop the publisher.
	EdgarLiveMaxAge     = 7 * 24 * time.Hour
	EdgarLiveMaxBytes   = 128 * 1024 * 1024 // 128 MiB
	EdgarLiveDuplicates = 2 * time.Minute
	// EdgarLiveAll matches every live EDGAR subject.
	EdgarLiveAll = "edgar_live.>"

	// SubjectEdgarLiveStatements carries one new filing with its facts, the
	// same body as SubjectEdgarStatementsFiling.
	SubjectEdgarLiveStatements = "edgar_live.statements"
)

// EdgarLiveConfig is the EDGAR_LIVE stream definition.
func EdgarLiveConfig(replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:       EdgarLive,
		Subjects:   []string{EdgarLiveAll},
		Retention:  jetstream.LimitsPolicy,
		MaxAge:     EdgarLiveMaxAge,
		MaxBytes:   EdgarLiveMaxBytes,
		Duplicates: EdgarLiveDuplicates,
		Replicas:   replicas,
	}
}

// Wildcard matches every subject one or more tokens below subject:
// Wildcard(SubjectQuote) is "market.quote.>".
func Wildcard(subject string) string { return subject + ".>" }
