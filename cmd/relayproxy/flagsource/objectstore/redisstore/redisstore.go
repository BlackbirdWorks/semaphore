package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

// FlagFile is a virtual flag file: the keys under Prefix are the flags of one flag file named Key, one flag for each
// key, as GO Feature Flag lays them out in Redis (see [Store]).
type FlagFile struct {
	// Key is the name a source reads the flag file by: a clean relative key that ends in .json. It stands in front of
	// a real key of the same name.
	Key string
	// Prefix is the prefix of the keys that hold one flag each. The flag is named by the key without the prefix. Empty
	// takes every key of the database.
	Prefix string
}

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

	virtual := make(map[string]string, len(cfg.FlagFiles))

	for _, file := range cfg.FlagFiles {
		_, dup := virtual[file.Key]

		switch {
		case !storekit.ValidCloudKey(file.Key) || !strings.HasSuffix(strings.ToLower(file.Key), ".json"):
			return nil, fmt.Errorf("%w: a flag file key is a clean relative key that ends in .json",
				objectstore.ErrInvalidConfig)
		case dup:
			return nil, fmt.Errorf("%w: two flag files have the same key", objectstore.ErrInvalidConfig)
		case !validPrefix(file.Prefix):
			return nil, fmt.Errorf("%w: a flag file prefix is not usable", objectstore.ErrInvalidConfig)
		}

		virtual[file.Key] = file.Prefix
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = storekit.DefaultCloudRequestTimeout
	}

	return &Store{client: cfg.Client, cluster: cfg.Cluster, virtual: virtual, timeout: timeout}, nil
}

// validPrefix reports whether a prefix of keys can be asked for: no control character, and short enough to name a key.
func validPrefix(prefix string) bool {
	return len(prefix) <= storekit.MaxCloudKeyBytes && !strings.ContainsFunc(prefix, unicode.IsControl)
}

// Format implements [fmt.Formatter]: every verb prints the kind of the store and nothing of the setting.
func (*Store) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte("RedisStore{}")) }

// Close closes the client.
func (s *Store) Close() error {
	err := s.client.Close()
	if err != nil && !errors.Is(err, redis.ErrClosed) {
		return fmt.Errorf("close the redis client: %w", classifyClose(err))
	}

	return nil
}

// CloseIdleConnections does nothing: the pool of go-redis reaps its idle connections itself.
func (*Store) CloseIdleConnections() {}

// hashOf is the ETag and the marker of a value.
func hashOf(value []byte) string {
	sum := sha256.Sum256(value)

	return hex.EncodeToString(sum[:])
}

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

	return objectstore.Object{Bytes: value, ETag: etag}, nil
}

// object is the content of a key: the value of a real key, or the assembled flag file of a virtual one. limit bounds
// the assembled document.
func (s *Store) object(ctx context.Context, key string, limit int64) ([]byte, error) {
	if prefix, virtual := s.virtual[key]; virtual {
		return s.assemble(ctx, prefix, limit)
	}

	value, found, err := s.read(ctx, key)
	if err != nil {
		return nil, err
	}

	if !found {
		return nil, objectstore.ErrNotFound
	}

	return value, nil
}

// read is one GET. A key that is not there, or holds no string, is not found.
func (s *Store) read(ctx context.Context, key string) ([]byte, bool, error) {
	value, err := s.client.Get(ctx, key).Bytes()

	switch {
	case err == nil:
		return value, true, nil
	case errors.Is(err, redis.Nil), isWrongType(err):
		return nil, false, nil
	}

	return nil, false, classify(ctx, err)
}
