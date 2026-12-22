package valkeystore

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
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
	// Dial makes the valkey-go client of the connection, with its settings and its tracing hook. The store calls it at
	// the first read (and again at the next read after a failure), so that a server that is down at the start does not
	// stop it. The store owns the client: Close closes it.
	Dial func() (valkey.Client, error)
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

// Store is an [objectstore.ObjectStore] and [objectstore.Lister] on the string keys of a Valkey server. The layout is
// the one of the redis store of the relay: a key is an object, its value the content; List is SCAN with MATCH on the
// prefix; a key that holds no string is no object; the ETag and the marker of a listing are the SHA-256 of the value
// and the modification time is zero. A [FlagFile] is a key that does not exist on the server: Get scans the prefix and
// returns one JSON object, flag name to flag, sorted by name.
//
// The commands of a read go to the client of the connection as one batch (DoMulti), which sends them pipelined or not
// as the connection is configured. On a cluster every primary is scanned and the batch goes to the node of each key.
type Store struct {
	dial    func() (valkey.Client, error)
	client  valkey.Client
	dialing *dialCall
	virtual map[string]string
	reader  *keysync.Reader
	timeout time.Duration
	backoff time.Duration
	retries int
	mu      sync.Mutex
	// noRole is set when the server refused ROLE (an ACL): the probe goes without it and every read may lag.
	noRole atomic.Bool
	closed bool
}

// dialCall is a call of the dialer that reads wait for.
type dialCall struct {
	client valkey.Client
	err    error
	done   chan struct{}
}

// connection is the client of the store, as a value that a read passes on.
type connection struct{ valkey.Client }

// New checks the setting and returns the store. It sends no command and makes no client.
func New(cfg *Config) (*Store, error) {
	if cfg.Dial == nil {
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
		return nil, fmt.Errorf("valkey store: %w", err)
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = cloudtimeout.Default
	}

	store := &Store{dial: cfg.Dial, virtual: virtual, timeout: timeout, retries: retries, backoff: cfg.Backoff}

	store.reader, err = keysync.NewReader("valkey", keysync.SourceFunc{
		ProbeFunc:  store.probe,
		ScanFunc:   store.scan,
		ValuesFunc: store.values,
	}, cfg.Timing)
	if err != nil {
		return nil, fmt.Errorf("check valkey setting: %w", err)
	}

	return store, nil
}

// Format implements [fmt.Formatter]: every verb prints the kind of the store and nothing of the setting.
//
//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
func (*Store) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte("ValkeyStore{}")) }

// Close closes the client, when one was made.
//
// The client closes without the lock: its Close waits for the commands in flight, and a read must not wait for it.
func (s *Store) Close(context.Context) error {
	s.mu.Lock()

	s.closed = true

	client := s.client
	s.client = nil

	s.mu.Unlock()

	if client != nil {
		client.Close()
	}

	return nil
}

// CloseIdleConnections does nothing: valkey-go keeps its connections itself.
func (*Store) CloseIdleConnections() {}

// Get implements [objectstore.ObjectStore]. See [Store] for the rules; a [FlagFile] is read as the package
// documentation says (only what changed, when the prefix has its sorted set).
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if !storekit.ValidCloudKey(req.Key) {
		return objectstore.Object{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // the server keeps no versions
	}

	ctx, cancel := ctxwait.WithTimeoutUnbound(ctx, s.timeout)
	defer cancel()

	if prefix, virtual := s.virtual[req.Key]; virtual {
		return s.virtualFile(ctx, req, prefix)
	}

	value, err := s.object(ctx, req.Key, req.Limit)
	if err != nil {
		return objectstore.Object{}, err
	}

	etag := storekit.ValueHash(value)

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

// conn returns the client, made at the first call. A store that was closed has none. The client is made once, by one
// call of the dialer at a time, whatever number of reads wait for it; a read stops waiting at the end of its own
// context, and a client that is made after the store was closed is closed.
func (s *Store) conn(ctx context.Context) (*connection, error) {
	conn, err := s.rawConn(ctx)
	if err != nil {
		return nil, classify(ctx, err)
	}

	return conn, nil
}

// rawConn is [Store.conn] without the classification of the error: the check reads the class of the failure from it.
func (s *Store) rawConn(ctx context.Context) (*connection, error) {
	s.mu.Lock()

	switch {
	case s.closed:
		s.mu.Unlock()

		return nil, ErrUnavailable
	case s.client != nil:
		client := s.client

		s.mu.Unlock()

		return &connection{Client: client}, nil
	}

	call := s.dialing
	if call == nil {
		call = &dialCall{done: make(chan struct{})}
		s.dialing = call

		go s.makeClient(context.WithoutCancel(ctx), call)
	}

	s.mu.Unlock()

	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}

		return &connection{Client: call.client}, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("valkey store: %w", ctx.Err())
	}
}

// makeClient calls the dialer and keeps the client, unless the store was closed meanwhile: then it closes it.
func (s *Store) makeClient(ctx context.Context, call *dialCall) {
	var client valkey.Client

	var err error

	// a panic of the dial is its error: the waiters of the call are released and the next read dials again
	panicErr := panicguard.Call(ctx, "valkey store dial", func() { client, err = s.dial() })
	if panicErr != nil {
		client, err = nil, panicErr
	}

	s.mu.Lock()

	s.dialing = nil

	loser := false

	switch {
	case err != nil:
		call.err = err
	case s.closed:
		loser = true
		call.err = ErrUnavailable
	default:
		s.client = client
		call.client = client
	}

	s.mu.Unlock()
	close(call.done)

	// the client of a store that closed meanwhile closes without the lock, after the waiters were released
	if loser {
		client.Close()
	}
}
