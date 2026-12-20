// Package valkeystore is the Valkey adapter of the usage store port: it reads the keys that the relay's valkey usage
// exporter writes with a pipelined valkey-go client. It only fetches; every query decision
// (bucket choice, summing, paging arithmetic) is made by the usage client.
//
// The adapter never closes the client and adds no spans: the caller's client carries the instrumentation. An error
// never holds the address of the server, a key name, the prefix or a credential: a reply of the server is reduced to
// its code word ([store.ErrReplied]), any other failure of the connection to [store.ErrUnavailable]; the end of the
// context passes through. Cost: named keys are one pipelined round trip per call (one HMGET per bucket and 1,000
// keys); a whole flag set uses HSCAN pages of 1,000 fields, 32 buckets at a time.
//
// Use: two lines, `store, err := valkeystore.New(client, valkeystore.WithKeyPrefix("semaphore:usage"))` and
// `reader := usage.New(store)`; the prefix is optional.
package valkeystore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/retentions"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// DefaultKeyPrefix is the key prefix of [New] for an empty one: the keys of the exporter's default.
const DefaultKeyPrefix = layout.DefaultPrefix

// maxNoteSeconds is the largest number of seconds that fits a [time.Duration].
const maxNoteSeconds = math.MaxInt64 / int64(time.Second)

// Errors of the adapter; test them with [errors.Is].
var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("usage: nil valkey client")
	// ErrInvalidKeyPrefix is returned by [New] for a key prefix with a brace.
	ErrInvalidKeyPrefix = layout.ErrInvalidKeyPrefix
	// ErrUnexpectedReply is [store.ErrUnexpectedReply].
	ErrUnexpectedReply = store.ErrUnexpectedReply
	// ErrScanMoved is [store.ErrScanMoved].
	ErrScanMoved = store.ErrScanMoved
)

var (
	_ store.Store       = (*Store)(nil)
	_ retentions.Source = (*Store)(nil)
)

// Store implements [store.Store] on a Valkey client. It is safe for concurrent use.
//
// The cursor of Scan names the last entry of the previous page by (score, member), so a write between two pages moves
// no other entry; the first page is one ZRANGEBYSCORE with a LIMIT and a later page ships O(limit) members however many
// flags share one second. A page is exact or the call fails with [store.ErrScanMoved].
type Store struct {
	inner   *kvstore.Store
	client  valkey.Client
	keys    layout.Layout
	timeout time.Duration
}

// Option changes how [New] builds the store.
type Option func(*config)

type config struct {
	prefix  string
	timeout time.Duration
}

// New returns the adapter on the caller's client, which it never closes. A nil client is [ErrNilClient]; a prefix
// with a brace is [ErrInvalidKeyPrefix]; both are reported here, not at the first call. The options are
// [WithKeyPrefix] and [WithReadTimeout].
func New(client valkey.Client, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	var cfg config

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	keys, err := layout.New(cfg.prefix)
	if err != nil {
		return nil, fmt.Errorf("usage valkey adapter: %w", err)
	}

	return &Store{
		inner: kvstore.New(commands{client: client}, keys, "valkey", cfg.timeout), client: client, keys: keys,
		timeout: cfg.timeout,
	}, nil
}

// Counts implements [store.Store].
func (s *Store) Counts(
	ctx context.Context, flagSet string, res store.Granularity, from, until time.Time, keys []string,
) ([]store.KeySeries, error) {
	series, err := s.inner.Counts(ctx, flagSet, res, from, until, keys)
	if err != nil {
		return nil, fmt.Errorf("counts: %w", err)
	}

	return series, nil
}

// LastUsed implements [store.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	last, err := s.inner.LastUsed(ctx, flagSet, keys)
	if err != nil {
		return nil, fmt.Errorf("last used: %w", err)
	}

	return last, nil
}

// Scan implements [store.Store].
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	res, err := s.inner.Scan(ctx, flagSet, before, page)
	if err != nil {
		return store.KeyPage{}, fmt.Errorf("scan: %w", err)
	}

	return res, nil
}

// Retentions implements [retentions.Source]: it reads the note that the exporter writes at its start (one GET of
// the key "<prefix>:v1:retention"). ok is false when there is no note or its value is unreadable; an error is only a
// failed read.
func (s *Store) Retentions(ctx context.Context) (retentions.Note, bool, error) {
	if s.timeout > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}

	value, err := s.client.Do(ctx, s.client.B().Get().Key(s.keys.RetentionKey()).Build()).ToString()
	if valkeyerr.IsNil(err) {
		return retentions.Note{}, false, nil
	}

	if err != nil {
		return retentions.Note{}, false, reduce(ctx, err)
	}

	return readNote(value)
}

// readNote turns the value of the note into retentions; a value that is not readable is the same as no note. So is a
// note with a negative number of seconds or one too large for a [time.Duration]: the whole note is dropped. Zero is
// kept as written (a kind that is off).
func readNote(value string) (retentions.Note, bool, error) {
	note, err := layout.DecodeRetentions(value)
	if err == nil && noteFits(note) {
		return retentions.Note{
			Hourly:   time.Duration(note.HourlySeconds) * time.Second,
			Daily:    time.Duration(note.DailySeconds) * time.Second,
			LastUsed: time.Duration(note.LastUsedSeconds) * time.Second,
		}, true, nil
	}

	return retentions.Note{}, false, nil
}

// noteFits reports whether every number of seconds of the note is a valid [time.Duration].
func noteFits(note layout.Retentions) bool {
	for _, sec := range []int64{note.HourlySeconds, note.DailySeconds, note.LastUsedSeconds} {
		if sec < 0 || sec > maxNoteSeconds {
			return false
		}
	}

	return true
}

// WithKeyPrefix sets the key prefix of the keys to read; it must be the prefix of the exporter (the default is
// [DefaultKeyPrefix]). A prefix with a brace is [ErrInvalidKeyPrefix] from [New].
func WithKeyPrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

// WithReadTimeout bounds each call of the store ([store.Store.Counts], [store.Store.LastUsed], [store.Store.Scan], all
// its round trips together): a read that is not over by then fails with the deadline of the context, whatever the
// server does (a server that accepts the connection and stops answering holds a read otherwise until the caller's
// context ends). Zero or less sets no bound.
func WithReadTimeout(timeout time.Duration) Option {
	return func(c *config) { c.timeout = max(timeout, 0) }
}
