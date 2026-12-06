package usage

import (
	"time"
)

// Default retentions of the writer, used by [Client.FlagsHourly] and [Client.FlagsDaily] when none was told.
const (
	DefaultHourlyRetention = 168 * time.Hour
	DefaultDailyRetention  = 720 * time.Hour
	// DefaultLastUsedRetention is the writer's default retention of the last use of a flag: 365 days.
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
	prefix        string
	hourly, daily retention
	lastUsed      retention
}

// Option changes a [Client].
type Option func(*config)

// WithKeyPrefix sets the key prefix of the Valkey store; it must be the prefix of the exporter. It only applies to
// [NewValkey]; [New] ignores it. A prefix with a brace makes every call of the client fail with layout.ErrBadPrefix.
func WithKeyPrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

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
// prunes. Without it the client assumes [DefaultLastUsedRetention] for [Reader.Horizon].
func WithLastUsedRetention(d time.Duration) Option {
	return func(c *config) { c.lastUsed = retention{d: d, known: true} }
}

// WithClock sets the clock; the default is [time.Now]. The client tests a bucket against the told retention with it.
func WithClock(now func() time.Time) Option { return func(c *config) { c.now = now } }

// Client implements [Reader] over a [Store]. It holds only the store, the clock and the settings: it is safe for
// concurrent use and keeps no per-call state. All query logic lives here, so every adapter answers the same way.
type Client struct {
	store         Store
	now           func() time.Time
	hourly, daily retention
	lastUsed      retention
}

var _ Reader = (*Client)(nil)

// New returns a client on the store. [WithClock], [WithHourlyRetention] and [WithDailyRetention] apply;
// [WithKeyPrefix] belongs to the store and is ignored.
func New(store Store, opts ...Option) *Client {
	cfg := newConfig(opts)

	return &Client{store: store, now: cfg.now, hourly: cfg.hourly, daily: cfg.daily, lastUsed: cfg.lastUsed}
}

func newConfig(opts []Option) *config {
	cfg := &config{now: time.Now}

	for _, opt := range opts {
		opt(cfg)
	}

	return cfg
}
