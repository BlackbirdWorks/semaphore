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
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
)

// Errors of the exporter.
var (
	// ErrUnsupportedEvent is returned for an event that is not a usage record.
	ErrUnsupportedEvent = usagefold.ErrUnsupportedEvent
	// ErrBadRecord is returned for a usage record whose lastUsed is not an RFC 3339 instant.
	ErrBadRecord = usagefold.ErrBadRecord
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("valkeyexporter: closed")
	// ErrBatch is wrapped around the first failed command of a batch.
	ErrBatch = errors.New("valkeyexporter: write failed")
)

// DefaultKeyPrefix is the key prefix of an entry that sets none.
const DefaultKeyPrefix = layout.DefaultPrefix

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

// Export writes the records in one pipelined batch.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		return nil
	}

	keys, err := e.layout()
	if err != nil {
		return err
	}

	batch, err := usagefold.Fold(events, usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
	})
	if err != nil {
		return fmt.Errorf("valkeyexporter: %w", err)
	}

	if len(batch.Sets) == 0 {
		return nil
	}

	return e.flush(ctx, keys, batch.Sets)
}

// flush sends the batch of the sets as one pipeline.
func (e *Exporter) flush(ctx context.Context, keys layout.Layout, sets map[string]*usagefold.Set) error {
	e.mu.Lock()
	err := e.open()
	client := e.client
	e.mu.Unlock()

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

func (e *Exporter) commands(
	client valkey.Client, keys layout.Layout, sets map[string]*usagefold.Set, now time.Time,
) []valkey.Completed {
	var cmds []valkey.Completed

	horizon := e.LastUsedRetention
	cutoff := now.Add(-horizon).Unix()

	for _, name := range slices.Sorted(maps.Keys(sets)) {
		batch := sets[name]

		byKey := map[string]usagefold.Bucket{}

		for _, held := range batch.Hours {
			byKey[keys.HourBucket(name, held.Start).Key] = held
		}

		for _, held := range batch.Days {
			byKey[keys.DayBucket(name, held.Start).Key] = held
		}

		for _, key := range slices.Sorted(maps.Keys(byKey)) {
			data := byKey[key]

			for _, flag := range slices.Sorted(maps.Keys(data.Counts)) {
				cmds = append(cmds, client.B().Hincrby().Key(key).Field(flag).Increment(data.Counts[flag]).Build())
			}

			cmds = append(cmds, client.B().Expireat().Key(key).Timestamp(data.ExpireAt.Unix()).Build())
		}

		lastKey := keys.LastKey(name)
		members := client.B().Zadd().Key(lastKey).Gt().ScoreMember()

		for _, flag := range slices.Sorted(maps.Keys(batch.Last)) {
			members = members.ScoreMember(float64(batch.Last[flag]), flag)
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
