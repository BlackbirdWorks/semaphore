package redisstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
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
	// FlagFiles are the virtual flag files of the layout of GO Feature Flag.
	FlagFiles []FlagFile
	// RequestTimeout bounds one Get or List, every command of it together. Zero means
	// [storekit.DefaultCloudRequestTimeout].
	RequestTimeout time.Duration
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
// A [FlagFile] is a key that does not exist in Redis: Get scans the prefix, reads every key and returns one JSON
// object, flag name to flag, sorted by name. The scan is no snapshot: a key that changes while it runs is read as it is
// when it is read, and the next poll sees the settled state. A value that is not JSON fails the whole read, as it does
// for GO Feature Flag, so that a half-parsed document is never served.
type Store struct {
	client  redis.UniversalClient
	cluster *redis.ClusterClient
	virtual map[string]string
	timeout time.Duration
}

var (
	_ objectstore.ObjectStore = (*Store)(nil)
	_ objectstore.Lister      = (*Store)(nil)
)

// New checks the setting and returns the store. It sends no command.
func New(cfg *Config) (*Store, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("%w: no client", objectstore.ErrInvalidConfig)
	}

	if cfg.RequestTimeout < 0 || cfg.RequestTimeout > storekit.MaxCloudRequestTimeout {
		return nil, fmt.Errorf("%w: the request timeout is out of bounds", objectstore.ErrInvalidConfig)
	}

	virtual, err := storekit.KeyFlagFiles(cfg.FlagFiles)
	if err != nil {
		return nil, fmt.Errorf("redis store: %w", err)
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = storekit.DefaultCloudRequestTimeout
	}

	return &Store{client: cfg.Client, cluster: cfg.Cluster, virtual: virtual, timeout: timeout}, nil
}

// Format implements [fmt.Formatter]: every verb prints the kind of the store and nothing of the setting.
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

// object is the content of a key: the value of a real key, or the assembled flag file of a virtual one. limit bounds
// the value and the assembled document.
func (s *Store) object(ctx context.Context, key string, limit int64) ([]byte, error) {
	if prefix, virtual := s.virtual[key]; virtual {
		return s.assemble(ctx, prefix, limit)
	}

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
