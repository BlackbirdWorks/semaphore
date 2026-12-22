package redisstore

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
)

var (
	_ objectstore.ObjectStore = (*Store)(nil)
	_ objectstore.Lister      = (*Store)(nil)
)

// FlagFile is a virtual flag file: the keys under Prefix are the flags of one flag file named Key, one flag for each
// key, as GO Feature Flag lays them out in Redis (see [Store]).
type FlagFile = storekit.KeyFlagFile

// Config is the setting of a [Store].
type Config struct {
	// Client is the go-redis client of the connection, with its tracing hook. The store owns it from New: Close closes
	// it.
	Client redis.UniversalClient
	// Cluster is the same client as a cluster client, nil for a single server. A cluster is scanned master by master.
	Cluster *redis.ClusterClient
	// Retry is how many times a batch is read again, after the first attempt, when a value grew while it was read.
	// Nil means [storekit.DefaultRereads] (3), zero means no second attempt; the most is [storekit.MaxRereads].
	Retry *int
	// FlagFiles are the virtual flag files of the layout of GO Feature Flag.
	FlagFiles []FlagFile
	// Timing sets the overlap, the backstop interval and the elapsed source of the flag files that read only what
	// changed (zero values keep the defaults of [deltaset]). The mode is not the caller's: the store always runs its
	// sets in [deltaset.CountMode].
	Timing deltaset.Config
	// RequestTimeout bounds one Get or List, every command of it together. Zero means
	// [cloudtimeout.Default].
	RequestTimeout time.Duration
	// Backoff is the pause between two attempts of a batch. Zero means none; the most is [storekit.MaxRereadBackoff].
	// The pause ends at once when the read is cancelled or runs out of time.
	Backoff time.Duration
}

// Store is an [objectstore.ObjectStore] and [objectstore.Lister] on the string keys of a Redis server.
//
// A key is an object: its value is the content. Get is GET, List is SCAN with MATCH on the prefix (every key under it,
// a slash is only a character, the glob characters of the prefix taken as they are). A key that holds no string (a
// set of the segments, say) is no object. Redis keeps no version and no time for a key, so the ETag, and the marker of
// a listing, is the SHA-256 of the value: an unchanged value is never loaded twice, and the modification time is zero
// (a time of the server would differ between replicas, and Redis has none). A listing reads every value under the
// prefix to give that marker: use a prefix that holds flag files only.
//
// A [FlagFile] is a key that does not exist in Redis: Get returns one JSON object, flag name to flag, sorted by name,
// of the keys under its prefix. With the sorted set `<prefix>:updated` that a writer keeps (see [keysync]) a pass reads
// only the keys that changed; without it every pass scans the prefix and reads every key. The scan is no snapshot: a
// key that changes while it runs is read as it is when it is read, and the next poll sees the settled state. A value
// that is not JSON is left out like an unreadable item: the flag keeps the definition held (none at a cold start).
type Store struct {
	client  redis.UniversalClient
	cluster *redis.ClusterClient
	virtual map[string]string
	reader  *keysync.Reader
	timeout time.Duration
	backoff time.Duration
	retries int
	// noRole is set when the server refused ROLE (an ACL): the probe goes without it and every read may lag.
	noRole atomic.Bool
}

// New checks the setting and returns the store. It sends no command.
func New(cfg *Config) (*Store, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("%w: no client", objectstore.ErrInvalidConfig)
	}

	if cfg.RequestTimeout < 0 || cfg.RequestTimeout > storekit.MaxCloudRequestTimeout {
		return nil, fmt.Errorf("%w: the request timeout is out of bounds", objectstore.ErrInvalidConfig)
	}

	retries, err := storekit.RereadLimits(cfg.Retry, cfg.Backoff)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", objectstore.ErrInvalidConfig, err)
	}

	virtual, err := storekit.KeyFlagFiles(cfg.FlagFiles)
	if err != nil {
		return nil, fmt.Errorf("redis store: %w", err)
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = cloudtimeout.Default
	}

	store := &Store{
		client:  cfg.Client,
		cluster: cfg.Cluster,
		virtual: virtual,
		timeout: timeout,
		retries: retries,
		backoff: cfg.Backoff,
	}

	store.reader, err = keysync.NewReader("redis", keysync.SourceFunc{
		ProbeFunc:  store.probe,
		ScanFunc:   store.scan,
		ValuesFunc: store.values,
	}, cfg.Timing)
	if err != nil {
		return nil, fmt.Errorf("check redis setting: %w", err)
	}

	return store, nil
}

// Format implements [fmt.Formatter]: every verb prints the kind of the store and nothing of the setting.
//
//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
func (*Store) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte("RedisStore{}")) }

// Close closes the client.
func (s *Store) Close(context.Context) error {
	err := s.client.Close()
	if err != nil && !errors.Is(err, redis.ErrClosed) {
		return fmt.Errorf("close the redis client: %w", classifyClose(err))
	}

	return nil
}

// CloseIdleConnections does nothing: the pool of go-redis reaps its idle connections itself.
func (*Store) CloseIdleConnections() {}

// hashOf is the ETag and the marker of a value.
func hashOf(value []byte) string { return storekit.ValueHash(value) }

// Get implements [objectstore.ObjectStore]. See [Store] for the rules.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if !storekit.ValidCloudKey(req.Key) {
		return objectstore.Object{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // Redis keeps no versions
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	if prefix, virtual := s.virtual[req.Key]; virtual {
		return s.virtualFile(ctx, req, prefix)
	}

	value, err := s.object(ctx, req.Key, req.Limit)
	if err != nil {
		return objectstore.Object{}, err
	}

	etag := hashOf(value)

	switch {
	case req.ETag == etag:
		return objectstore.Object{}, objectstore.ErrNotModified
	case int64(len(value)) > max(req.Limit, 0):
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	return objectstore.Object{Bytes: value, ETag: etag, Marker: etag}, nil
}

// object is the content of a real key; limit bounds the value.
func (s *Store) object(ctx context.Context, key string, limit int64) ([]byte, error) {
	var (
		content []byte
		found   bool
	)

	err := s.values(ctx, []string{key}, limit, func(_ string, value []byte) error {
		content, found = value, true

		return nil
	})
	if err != nil {
		return nil, err
	}

	if !found {
		return nil, objectstore.ErrNotFound
	}

	return content, nil
}
