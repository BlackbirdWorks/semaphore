package redisexporter

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
)

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "redisexporter: ".
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("redisexporter: closed")
	// ErrUnavailable is the class of a failure that is not a reply of the server and not the end of the context: a
	// connection that was refused, broke or timed out. The error of the client holds the address of the server, so
	// only the class reaches a log.
	ErrUnavailable = errors.New("redisexporter: store unavailable")
	// ErrBatch is wrapped around the first failed command of a batch.
	ErrBatch = errors.New("redisexporter: write failed")
)

// DefaultKeyPrefix is the key prefix of an entry that sets none.
const DefaultKeyPrefix = layout.DefaultPrefix

// Exporter writes usage records to Redis. See the package documentation. Build it as a literal; it must not be copied
// after its first use.
type Exporter struct {
	// Dial makes the client. It runs at the first export (and again after a failed dial), never when the exporter is
	// built, so a store that is down at start does not stop the relay.
	Dial func() (redis.UniversalClient, error)
	// Now is the clock of the pruning and of the expiry of the "last" set; nil takes [clock.Now].
	Now    func() time.Time
	client redis.UniversalClient
	// KeyPrefix starts every key; it holds no brace. Empty takes [DefaultKeyPrefix].
	KeyPrefix string
	// HourlyRetention is how long after its end an hourly bucket lives; zero turns hourly buckets off.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero turns daily buckets off.
	DailyRetention time.Duration
	// LastUsedRetention is how long after its last use a flag stays in the "last use" set; zero never prunes it.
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

	client := e.client
	e.client = nil

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("redisexporter: close: %w", err)
	}

	return nil
}

// Export writes the records in one pipeline.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		return nil
	}

	keys, err := layout.New(e.KeyPrefix)
	if err != nil {
		return fmt.Errorf("redisexporter: %w", err)
	}

	now := e.clockNow()

	batch, err := usagefold.Fold(events, usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
		LastUsedRetention: e.LastUsedRetention, Now: func() time.Time { return now },
	})
	if err != nil {
		return fmt.Errorf("redisexporter: %w", err)
	}

	if len(batch.Sets) == 0 {
		return nil
	}

	e.mu.Lock()
	err = e.open()
	client := e.client
	e.mu.Unlock()

	if err != nil {
		return err
	}

	pipe := client.Pipeline()
	e.queue(ctx, pipe, keys, batch, now)

	cmds, err := pipe.Exec(ctx)
	if err == nil {
		return nil
	}

	failed := 0

	for _, cmd := range cmds {
		if cmd.Err() != nil {
			failed++
		}
	}

	return fmt.Errorf("%w: %d of %d commands failed: %w", ErrBatch, failed, len(cmds), errorClass(err))
}

// replyError is the error of a command that the server answered. It keeps the code word of the reply only: the text of
// a reply can hold a key name (an ACL refusal names the key, and so the flag set) or an address (MOVED).
type replyError struct{ code string }

func (e *replyError) Error() string { return "redisexporter: store replied " + e.code }

// replyCode is the first word of a reply text (NOPERM, MOVED, WRONGTYPE, ERR), "ERR" when there is none.
func replyCode(text string) string {
	if code, _, _ := strings.Cut(strings.TrimSpace(text), " "); code != "" {
		return code
	}

	return "ERR"
}

// errorClass reduces the error of a command that the server answered to its code word, keeps the end of the context,
// and reduces any other failure (the error of the client holds the address) to [ErrUnavailable].
func errorClass(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	if reply, replied := errors.AsType[redis.Error](err); replied {
		return &replyError{code: replyCode(reply.Error())}
	}

	return ErrUnavailable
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
		return fmt.Errorf("redisexporter: connect: %w", err)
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

// queue puts the commands of the batch in the pipeline, in the order of the Valkey exporter.
func (e *Exporter) queue(
	ctx context.Context,
	pipe redis.Pipeliner,
	keys layout.Layout,
	folded usagefold.Batch,
	now time.Time,
) {
	horizon := e.LastUsedRetention

	for _, name := range folded.SetNames() {
		batch := folded.Sets[name]

		for _, held := range batch.KeyedBuckets(keys, name) {
			for _, flag := range held.FlagKeys() {
				pipe.HIncrBy(ctx, held.Key, flag, held.Counts[flag])
			}

			pipe.ExpireAt(ctx, held.Key, held.ExpireAt)
		}

		lastKey := keys.LastKey(name)
		members := make([]redis.Z, 0, len(batch.Last))

		for _, flag := range batch.FlagKeys() {
			members = append(members, redis.Z{Score: float64(batch.Last[flag]), Member: flag})
		}

		pipe.ZAddArgs(ctx, lastKey, redis.ZAddArgs{GT: true, Members: members})

		if horizon <= 0 {
			// never prune: a ttl that a replica of an older setting put back goes with every flush
			pipe.Persist(ctx, lastKey)

			continue
		}

		pipe.ZRemRangeByScore(ctx, lastKey, "-inf", "("+strconv.FormatInt(usagefold.Cutoff(now, horizon), 10))
		pipe.ExpireAt(ctx, lastKey, batch.LastExpireAt)
	}
}
