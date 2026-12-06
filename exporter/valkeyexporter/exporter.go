package valkeyexporter

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/internal/replycode"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
)

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "valkeyexporter: ".
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("valkeyexporter: closed")
	// ErrUnavailable is the class of a failure that is not a reply of the server and not the end of the context: a
	// connection that was refused, broke or timed out. The error of the client holds the address of the server, so
	// only the class reaches a log.
	ErrUnavailable = errors.New("valkeyexporter: store unavailable")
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

	now := e.clockNow()

	batch, err := usagefold.Fold(events, usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
		LastUsedRetention: e.LastUsedRetention, Now: func() time.Time { return now },
	})
	if err != nil {
		return fmt.Errorf("valkeyexporter: %w", err)
	}

	if len(batch.Sets) == 0 {
		return nil
	}

	return e.flush(ctx, keys, batch, now)
}

// flush sends the batch of the sets as one pipeline.
func (e *Exporter) flush(ctx context.Context, keys layout.Layout, batch usagefold.Batch, now time.Time) error {
	e.mu.Lock()
	err := e.open()
	client := e.client
	e.mu.Unlock()

	if err != nil {
		return err
	}

	cmds := e.commands(client, keys, batch, now)

	var (
		failed int
		first  error
	)

	for _, res := range client.DoMulti(ctx, cmds...) {
		resErr := replyOnly(res.Error())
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
	client valkey.Client, keys layout.Layout, folded usagefold.Batch, now time.Time,
) []valkey.Completed {
	var cmds []valkey.Completed

	horizon := e.LastUsedRetention
	cutoff := usagefold.Cutoff(now, horizon)

	for _, name := range folded.SetNames() {
		batch := folded.Sets[name]

		for _, held := range batch.KeyedBuckets(keys, name) {
			for _, flag := range held.FlagKeys() {
				cmds = append(cmds, client.B().Hincrby().Key(held.Key).Field(flag).Increment(held.Counts[flag]).Build())
			}

			cmds = append(cmds, client.B().Expireat().Key(held.Key).Timestamp(held.ExpireAt.Unix()).Build())
		}

		lastKey := keys.LastKey(name)
		members := client.B().Zadd().Key(lastKey).Gt().ScoreMember()

		for _, flag := range batch.FlagKeys() {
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
			client.B().Expireat().Key(lastKey).Timestamp(batch.LastExpireAt.Unix()).Build(),
		)
	}

	return cmds
}

// replyError is the error of a command that the server answered. It keeps the code word of the reply only: the text of
// a reply can hold a key name (an ACL refusal names the key, and so the flag set) or an address (MOVED).
type replyError struct{ code string }

func (e *replyError) Error() string { return "valkeyexporter: store replied " + e.code }

// replyOnly reduces the error of a command. A reply of the server is reduced to its code word (NOPERM, MOVED,
// WRONGTYPE, ERR) and the end of a context is kept; any other failure (the error of the client holds the address of the
// server) is [ErrUnavailable].
func replyOnly(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	if _, replied := valkey.IsValkeyErr(err); replied {
		return &replyError{code: replycode.Of(err.Error())}
	}

	return ErrUnavailable
}
