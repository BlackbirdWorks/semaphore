package valkeyexporter

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
)

// Errors of the exporter.
var (
	// ErrUnsupportedEvent is returned for an event that is not a usage record.
	ErrUnsupportedEvent = errors.New("valkeyexporter: only usage records are exported")
	// ErrBadRecord is returned for a usage record whose lastUsed is not an RFC 3339 instant.
	ErrBadRecord = errors.New("valkeyexporter: unreadable usage record")
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("valkeyexporter: closed")
	// ErrBatch is wrapped around the first failed command of a batch.
	ErrBatch = errors.New("valkeyexporter: write failed")
)

// Defaults of the exporter, used by the relay when the entry does not set them.
const (
	DefaultKeyPrefix       = layout.DefaultPrefix
	DefaultHourlyRetention = 7 * 24 * time.Hour
	DefaultDailyRetention  = 30 * 24 * time.Hour
	// DefaultLastUsedRetention is how long the "last use" of a flag is kept after its last use: 365 days.
	DefaultLastUsedRetention = 365 * 24 * time.Hour
)

// Exporter writes usage records to Valkey. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	// Dial makes the client. It runs at the first export (and again after a failed dial), never when the exporter is
	// built, so a store that is down at start does not stop the relay.
	Dial func() (valkey.Client, error)
	// Now is the clock of the pruning and of the expiry of the "last" set; nil takes [clock.Now].
	Now    func() time.Time
	client valkey.Client
	// KeyPrefix starts every key; it holds no brace. Empty takes [DefaultKeyPrefix].
	KeyPrefix string
	// HourlyRetention is how long after its end an hourly bucket lives; zero turns hourly buckets off.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero turns daily buckets off.
	DailyRetention time.Duration
	// LastUsedRetention is how long after its last use a flag stays in the "last use" set; zero never prunes it. It
	// is independent of the bucket retentions: "unused for 90 days" needs more than the buckets keep.
	LastUsedRetention time.Duration

	mu     sync.Mutex
	closed bool
}

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// Close closes the client, if one was made. Exports after it fail with [ErrClosed].
func (e *Exporter) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.closed = true

	if e.client != nil {
		e.client.Close()
		e.client = nil
	}

	return nil
}

// bucket is the counts of one bucket key of a flush.
type bucket struct {
	counts map[string]int64
	// expireAt is the end of the bucket plus the retention.
	expireAt int64
}

// setBatch is what one flush writes for one flag set.
type setBatch struct {
	buckets map[string]*bucket
	last    map[string]int64
}

func (b *setBatch) add(key string, expireAt time.Time, flag string, count int64) {
	held := b.buckets[key]
	if held == nil {
		held = &bucket{counts: map[string]int64{}, expireAt: expireAt.Unix()}
		b.buckets[key] = held
	}

	held.counts[flag] += count
}

// Export writes the records in one pipelined batch.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		return nil
	}

	sets, err := e.collect(events)
	if err != nil {
		return err
	}

	if len(sets) == 0 {
		return nil
	}

	return e.flush(ctx, sets)
}

// flush sends the batch of the sets as one pipeline.
func (e *Exporter) flush(ctx context.Context, sets map[string]*setBatch) error {
	e.mu.Lock()
	err := e.open()
	client := e.client
	e.mu.Unlock()

	if err != nil {
		return err
	}

	keys, err := e.layout()
	if err != nil {
		return err
	}

	cmds := e.commands(client, keys, sets, e.clockNow())

	var (
		failed int
		first  error
	)

	for _, res := range client.DoMulti(ctx, cmds...) {
		resErr := res.Error()
		if resErr != nil {
			failed++

			if first == nil {
				first = resErr
			}
		}
	}

	if first != nil {
		return fmt.Errorf("%w: %d of %d commands failed: %w", ErrBatch, failed, len(cmds), first)
	}

	return nil
}

// open makes the client when there is none; the caller holds the lock.
func (e *Exporter) open() error {
	if e.closed {
		return ErrClosed
	}

	if e.client != nil {
		return nil
	}

	client, err := e.Dial()
	if err != nil {
		return fmt.Errorf("valkeyexporter: connect: %w", err)
	}

	e.client = client

	return nil
}

func (e *Exporter) clockNow() time.Time {
	if e.Now != nil {
		return e.Now()
	}

	return clock.Now()
}

// layout is the key layout of the exporter's prefix, the one the reader package uses.
func (e *Exporter) layout() (layout.Layout, error) {
	keys, err := layout.New(e.KeyPrefix)
	if err != nil {
		return layout.Layout{}, fmt.Errorf("valkeyexporter: %w", err)
	}

	return keys, nil
}

// collect folds the records into counts for each flag set and bucket, and the newest use of each flag.
func (e *Exporter) collect(events []exporter.ExportableEvent) (map[string]*setBatch, error) {
	sets := map[string]*setBatch{}

	keys, err := e.layout()
	if err != nil {
		return nil, err
	}

	for _, event := range events {
		rec, ok := event.(*exporter.UsageEvent)
		if !ok {
			return nil, fmt.Errorf("%w: %T", ErrUnsupportedEvent, event)
		}

		if rec.Count <= 0 {
			continue
		}

		used, parseErr := time.Parse(time.RFC3339Nano, rec.LastUsed)
		if parseErr != nil {
			return nil, fmt.Errorf("%w: lastUsed %q", ErrBadRecord, rec.LastUsed)
		}

		used = used.UTC()

		batch := sets[rec.FlagSet]
		if batch == nil {
			batch = &setBatch{buckets: map[string]*bucket{}, last: map[string]int64{}}
			sets[rec.FlagSet] = batch
		}

		if e.HourlyRetention > 0 {
			held := keys.HourBucket(rec.FlagSet, used)
			batch.add(held.Key, held.End.Add(e.HourlyRetention), rec.Key, rec.Count)
		}

		if e.DailyRetention > 0 {
			held := keys.DayBucket(rec.FlagSet, used)
			batch.add(held.Key, held.End.Add(e.DailyRetention), rec.Key, rec.Count)
		}

		batch.last[rec.Key] = max(batch.last[rec.Key], used.Unix())
	}

	return sets, nil
}

func (e *Exporter) commands(
	client valkey.Client, keys layout.Layout, sets map[string]*setBatch, now time.Time,
) []valkey.Completed {
	var cmds []valkey.Completed

	horizon := e.LastUsedRetention
	cutoff := now.Add(-horizon).Unix()

	for _, name := range slices.Sorted(maps.Keys(sets)) {
		batch := sets[name]

		for _, key := range slices.Sorted(maps.Keys(batch.buckets)) {
			data := batch.buckets[key]

			for _, flag := range slices.Sorted(maps.Keys(data.counts)) {
				cmds = append(cmds, client.B().Hincrby().Key(key).Field(flag).Increment(data.counts[flag]).Build())
			}

			cmds = append(cmds, client.B().Expireat().Key(key).Timestamp(data.expireAt).Build())
		}

		lastKey := keys.LastKey(name)
		members := client.B().Zadd().Key(lastKey).Gt().ScoreMember()

		for _, flag := range slices.Sorted(maps.Keys(batch.last)) {
			members = members.ScoreMember(float64(batch.last[flag]), flag)
		}

		cmds = append(cmds, members.Build())

		if horizon <= 0 {
			// never prune: a ttl that a replica of an older setting put back goes with every flush
			cmds = append(cmds, client.B().Persist().Key(lastKey).Build())

			continue
		}

		cmds = append(cmds,
			client.B().Zremrangebyscore().Key(lastKey).Min("-inf").Max("("+strconv.FormatInt(cutoff, 10)).Build(),
			client.B().Expireat().Key(lastKey).Timestamp(now.Add(horizon).Unix()).Build(),
		)
	}

	return cmds
}
