package usage

import (
	"errors"
	"fmt"
	"time"

	"github.com/valkey-io/valkey-go"
)

// Errors of the reader; test them with [errors.Is].
var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("usage: nil valkey client")
	// ErrInvalidPeriod is returned when from is not before to.
	ErrInvalidPeriod = errors.New("usage: period must have from before to")
	// ErrInvalidGranularity is returned for a granularity that is neither [Hour] nor [Day].
	ErrInvalidGranularity = errors.New("usage: unknown granularity")
	// ErrResolutionUnavailable is returned when the retention told to the reader says that the buckets the call needs
	// are off.
	ErrResolutionUnavailable = errors.New("usage: no buckets of the needed resolution")
	// ErrStore wraps a failure of the store: a connection, a timeout, an error answer.
	ErrStore = errors.New("usage: store failed")
	// ErrUnexpectedReply is returned for an answer that has not the shape of the command.
	ErrUnexpectedReply = errors.New("usage: unexpected reply")
)

// Reader reads usage counts. It is safe for concurrent use. The caller owns the client: Reader never closes it.
type Reader struct {
	client valkey.Client
	now    func() time.Time
	layout Layout
	// hourly and daily are the retention of the writer, when the caller told it.
	hourly, daily retention
}

// retention is what the reader knows of the writer's retention of one resolution.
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

// Option changes a [Reader].
type Option func(*Reader)

// WithKeyPrefix sets the key prefix; it must be the prefix of the exporter. A prefix with a brace makes [New] fail with
// [ErrBadPrefix].
func WithKeyPrefix(prefix string) Option {
	return func(r *Reader) { r.layout = Layout{prefix: prefix} }
}

// WithHourlyRetention tells the reader how long the writer keeps hourly buckets after their end; zero or less says that
// hourly buckets are off. Without it the reader assumes nothing and reads whatever is there.
func WithHourlyRetention(d time.Duration) Option {
	return func(r *Reader) { r.hourly = retention{d: d, known: true} }
}

// WithDailyRetention is [WithHourlyRetention] for daily buckets.
func WithDailyRetention(d time.Duration) Option {
	return func(r *Reader) { r.daily = retention{d: d, known: true} }
}

// WithClock sets the clock that tests a bucket against the told retention; the default is [time.Now].
func WithClock(now func() time.Time) Option {
	return func(r *Reader) { r.now = now }
}

// New returns a reader on the client. A nil client is [ErrNilClient].
func New(client valkey.Client, opts ...Option) (*Reader, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	reader := &Reader{client: client, now: time.Now, layout: Layout{prefix: DefaultKeyPrefix}}

	for _, opt := range opts {
		opt(reader)
	}

	layout, err := NewLayout(reader.layout.prefix)
	if err != nil {
		return nil, err
	}

	reader.layout = layout

	return reader, nil
}

// Layout is the key layout the reader uses.
func (r *Reader) Layout() Layout { return r.layout }

func storeErr(err error) error { return fmt.Errorf("%w: %w", ErrStore, err) }
