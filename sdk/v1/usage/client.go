package usage

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/retentions"
)

// Default retentions of the writer, used by [Client.FlagsHourly] and [Client.FlagsDaily] when none was told.
const (
	DefaultHourlyRetention = 168 * time.Hour
	DefaultDailyRetention  = 720 * time.Hour
	// DefaultLastUsedRetention is the relay exporter's default retention of the last use of a flag: 365 days. The
	// client never assumes it: pass it to [WithLastUsedRetention] to say that the writer runs with the default.
	DefaultLastUsedRetention = 8760 * time.Hour
)

// learnTimeout bounds one read of the note: the read does not belong to the caller that started it, so the context of
// that caller cannot end it.
const learnTimeout = 30 * time.Second

// retention is what the client knows of the writer's retention of one resolution.
type retention struct {
	d     time.Duration
	known bool
}

// config is what the options set.
type config struct {
	source   retentions.Source
	now      func() time.Time
	hourly   retention
	daily    retention
	lastUsed retention
}

// Option changes a [Client]; [New] takes it.
type Option func(*config)

// Client answers the questions about flag usage over a [Store]. It holds only the store, the clock and the
// settings: it is safe for
// concurrent use and keeps no per-call state. All query logic lives here, so every adapter answers the same way. The
// zero Client (and a nil one) is not usable but does not panic: every call returns [ErrNilStore].
type Client struct {
	store   Store
	source  retentions.Source
	now     func() time.Time
	learned atomic.Pointer[retentionSet]
	flight  *learnFlight // the read of the note that is in progress, nil when none is
	told    retentionSet // what the options told: never changes
	learnMu sync.Mutex   // guards flight
}

// learnFlight is one read of the note of the writer. done is closed when it ended; every caller that came while it
// ran waits on it, so a failing source is read once for all of them.
type learnFlight struct {
	done chan struct{}
}

// retentionSet is the retention of each resolution.
type retentionSet struct {
	hourly   retention
	daily    retention
	lastUsed retention
}

// off reports that the writer is known to write no bucket of this resolution.
func (r retention) off() bool { return r.known && r.d <= 0 }

// expired reports that a bucket that ended at end is known to be gone at now.
func (r retention) expired(end, now time.Time) bool {
	return r.known && r.d > 0 && !end.Add(r.d).After(now)
}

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

// WithRetentionSource makes the client learn the retentions of the writer from the source, once, at its first call,
// with the context of that call. A retention told with [WithHourlyRetention], [WithDailyRetention] or
// [WithLastUsedRetention] wins over the announced one. When the source has no note or cannot be read, the client
// behaves as if it was told nothing: it reads what the store holds, with no error.
func WithRetentionSource(source retentions.Source) Option {
	return func(c *config) { c.source = source }
}

// WithClock sets the clock that the client tests a bucket against the told retention with. It exists for tests and for
// replaying a past moment; the default is the real clock ([time.Now]), read as UTC.
func WithClock(now func() time.Time) Option { return func(c *config) { c.now = now } }

// New returns a client on the store, which is the adapter that its own package built from the caller's client (for
// example valkeystore.New). A nil store is not a panic: every call of the client returns [ErrNilStore] (not wrapped in
// [ErrStore]: it is a programming error that a retry cannot cure).
func New(backend Store, opts ...Option) *Client {
	//nolint:forbidigo // public SDK default clock; callers can inject WithClock
	cfg := &config{now: time.Now}

	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	return &Client{
		store:  backend,
		now:    cfg.now,
		told:   retentionSet{hourly: cfg.hourly, daily: cfg.daily, lastUsed: cfg.lastUsed},
		source: cfg.source,
	}
}

// current is the retentions in use: the told ones, completed with what the source gave once a read of it worked. A set
// is never changed after it is published, so a call that holds one reads it without a lock.
func (c *Client) current() retentionSet {
	if set := c.learned.Load(); set != nil {
		return *set
	}

	return c.told
}

// ready is the error of a client that cannot work: a nil or zero client, or a nil store.
func (c *Client) ready(ctx context.Context) error {
	return c.readyFor(ctx, 1)
}

// readyFor is [Client.ready] for a call that selects n flags: a call that selects none makes no store call, so it asks
// no source for the retentions.
func (c *Client) readyFor(ctx context.Context, n int) error {
	if c == nil || c.store == nil {
		return ErrNilStore
	}

	if n > 0 && c.source != nil && c.learned.Load() == nil {
		if c.told.hourly.known && c.told.daily.known && c.told.lastUsed.known {
			// every retention was told, and a told one wins over the announced one: the note has nothing to add
			return check(ctx)
		}

		return c.learnRetentions(ctx)
	}

	return nil
}

// learnRetentions fills the retentions that were not told from the note of the writer. A read that fails, or that
// finds no note, leaves the client as it was and the next call asks again; the first read that works is the last. The
// set that it makes is published whole, so a call in use never sees a field change.
//
// One read runs at a time, in its own goroutine, and every caller that comes meanwhile waits for it: a source that
// fails is read once for all of them, and a source that blocks holds no caller past the end of its own context, whose
// error is returned.
func (c *Client) learnRetentions(ctx context.Context) error {
	err := check(ctx) // a call that has ended starts no read
	if err != nil {
		return err
	}

	c.learnMu.Lock()

	if c.learned.Load() != nil {
		c.learnMu.Unlock()

		return nil
	}

	flight := c.flight
	if flight == nil {
		flight = &learnFlight{done: make(chan struct{})}
		c.flight = flight

		go c.readNote(context.WithoutCancel(ctx), flight)
	}

	c.learnMu.Unlock()

	select {
	case <-flight.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for the retentions of the writer: %w", ctx.Err())
	}
}

// readNote is the read of the flight. It publishes the learned set when the read works, then ends the flight.
func (c *Client) readNote(ctx context.Context, flight *learnFlight) {
	defer func() {
		c.learnMu.Lock()
		c.flight = nil
		c.learnMu.Unlock()
		close(flight.done)
	}()

	ctx, cancel := context.WithTimeout(ctx, learnTimeout)
	defer cancel()

	found, ok, err := c.source.Retentions(ctx)
	if err != nil || !ok {
		return
	}

	set := c.told

	for _, fill := range []struct {
		told *retention
		d    time.Duration
	}{{&set.hourly, found.Hourly}, {&set.daily, found.Daily}, {&set.lastUsed, found.LastUsed}} {
		if !fill.told.known {
			*fill.told = retention{d: fill.d, known: true}
		}
	}

	c.learned.Store(&set)
}

// nowUTC reads the clock once.
func (c *Client) nowUTC() time.Time {
	if c.now == nil {
		//nolint:forbidigo // public SDK default clock; callers can inject WithClock
		return time.Now().UTC()
	}

	return c.now().UTC()
}
