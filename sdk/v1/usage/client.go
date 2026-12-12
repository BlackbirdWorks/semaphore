package usage

import (
	"time"
)

// Default retentions of the writer, used by [Client.FlagsHourly] and [Client.FlagsDaily] when none was told.
const (
	DefaultHourlyRetention = 168 * time.Hour
	DefaultDailyRetention  = 720 * time.Hour
	// DefaultLastUsedRetention is the relay exporter's default retention of the last use of a flag: 365 days. The
	// client never assumes it: pass it to [WithLastUsedRetention] to say that the writer runs with the default.
	DefaultLastUsedRetention = 8760 * time.Hour
)

// retention is what the client knows of the writer's retention of one resolution.
type retention struct {
	d     time.Duration
	known bool
}

// off reports that the writer is known to write no bucket of this resolution.
func (r retention) off() bool { return r.known && r.d <= 0 }

// expired reports that a bucket that ended at end is known to be gone at now.
func (r retention) expired(end, now time.Time) bool {
	return r.known && r.d > 0 && !end.Add(r.d).After(now)
}

// config is what the options set.
type config struct {
	now           func() time.Time
	hourly, daily retention
	lastUsed      retention
}

// Option changes a [Client]; [New] takes it.
type Option func(*config)

// WithHourlyRetention tells the client how long the writer keeps hourly buckets after their end; zero or less says
// hourly buckets are off. Without it the client assumes nothing and reads whatever is there (and
// [DefaultHourlyRetention] bounds [Client.FlagsHourly]).
func WithHourlyRetention(d time.Duration) Option {
	return func(c *config) { c.hourly = retention{d: d, known: true} }
}

// WithDailyRetention is [WithHourlyRetention] for daily buckets.
func WithDailyRetention(d time.Duration) Option {
	return func(c *config) { c.daily = retention{d: d, known: true} }
}

// WithLastUsedRetention tells the client how long the writer keeps the last use of a flag; zero or less says it never
// prunes. Without it [Client.Horizon] is the zero time ("unknown": the client was not told that the writer forgets).
func WithLastUsedRetention(d time.Duration) Option {
	return func(c *config) { c.lastUsed = retention{d: d, known: true} }
}

// WithClock sets the clock that the client tests a bucket against the told retention with. It exists for tests and for
// replaying a past moment; the default is the real clock ([time.Now]), read as UTC.
func WithClock(now func() time.Time) Option { return func(c *config) { c.now = now } }

// Client answers the questions about flag usage over a [Store]. It holds only the store, the clock and the
// settings: it is safe for
// concurrent use and keeps no per-call state. All query logic lives here, so every adapter answers the same way. The
// zero Client (and a nil one) is not usable but does not panic: every call returns [ErrNilStore].
type Client struct {
	store         Store
	now           func() time.Time
	hourly, daily retention
	lastUsed      retention
}

// New returns a client on the store, which is the adapter that its own package built from the caller's client (for
// example valkeystore.New). A nil store is not a panic: every call of the client returns [ErrNilStore] (not wrapped in
// [ErrStore]: it is a programming error that a retry cannot cure).
func New(backend Store, opts ...Option) *Client {
	cfg := &config{now: time.Now}

	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	return &Client{store: backend, now: cfg.now, hourly: cfg.hourly, daily: cfg.daily, lastUsed: cfg.lastUsed}
}

// ready is the error of a client that cannot work: a nil or zero client, or a nil store.
func (c *Client) ready() error {
	if c == nil || c.store == nil {
		return ErrNilStore
	}

	return nil
}

// nowUTC reads the clock once.
func (c *Client) nowUTC() time.Time {
	if c.now == nil {
		return time.Now().UTC()
	}

	return c.now().UTC()
}
