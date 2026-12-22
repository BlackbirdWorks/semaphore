package dynamostore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

// overallFactor is the number of request timeouts that one read of a file may take: with the default of 30 seconds
// the read ends after 5 minutes, whatever the pages are.
const overallFactor = 10

// keySuffix ends the key of a flag set: the file is the key without it.
const keySuffix = ".json"

// componentDynamoDB is the value of the component attribute of the lines of the store.
const componentDynamoDB = "dynamostore"

var (
	// ErrFileRefused is the cause of a key that is no file name followed by ".json", or whose file name makes no
	// partition key (empty, not UTF-8, too long).
	ErrFileRefused = errors.New("objectstore: the key is no file name with the .json suffix")
	// ErrTableRefused is the cause of a table name that DynamoDB does not allow.
	ErrTableRefused = errors.New("objectstore: the DynamoDB table name is not valid")
)

var _ objectstore.ObjectStore = (*Store)(nil)

// Provider gives the DynamoDB client of a named connection. The connection factory (internal/connection) implements
// it. The store asks on every call, so a client the factory replaced after a reload is picked up and there is never a
// second client for the connection.
type Provider interface {
	DynamoDB(ctx context.Context, name string) (*dynamodb.Client, error)
}

// Store is an [objectstore.ObjectStore] on the single table of a connection (see [dynamokey]): a key is a file
// and ".json" (flags.json is the file flags, the items with the partition key v1#flags), and the answer is one JSON
// document, the flag file, with one flag for each live item of the file.
//
// The store reads a file in full on the first pass and then only what changed (see [Store.Get]); it keeps the
// state in memory and starts no goroutine.
type Store struct {
	objectstore.NoLifecycle

	provider Provider
	logger   *slog.Logger
	group    *deltaset.Group
	cache    map[string]assembled
	// unreadable are the flag keys of each file whose item cannot be read, with the update time they were found at;
	// empty is the files whose last full read found no item at all.
	unreadable map[string]map[string]int64
	empty      map[string]bool
	wait       func(ctx context.Context, round int) error
	connection string
	table      string
	leftOut    storekit.LeftOut
	// broken counts the unreadable flags of a file for the log.
	broken  storekit.LeftOut
	timeout time.Duration
	overlap time.Duration
	mu      sync.Mutex
}

// assembled is the last flag file the store built for a file. owner is the set it was built from: a file that came
// back after Retain has another set, and never serves the file of the old one.
type assembled struct {
	owner *deltaset.Set
	etag  string
	body  []byte
}

// Option adjusts a [Store].
type Option func(*config)

type config struct {
	backoff func(round int) time.Duration
	table   string
	timing  deltaset.Config
	timeout time.Duration
}

// WithTable names the table of the connection. Empty keeps [dynamokey.DefaultTable].
func WithTable(name string) Option {
	return func(c *config) {
		if name != "" {
			c.table = name
		}
	}
}

// WithRequestTimeout bounds each call of a read (a page of a Query, a BatchGetItem) with all the attempts of the
// SDK. The read as a whole has a deadline of [overallFactor] times that, and the context of the caller. Zero or less
// keeps [cloudtimeout.Default].
func WithRequestTimeout(timeout time.Duration) Option {
	return func(c *config) {
		if timeout > 0 {
			c.timeout = timeout
		}
	}
}

// WithTiming sets the overlap, the backstop and reconcile intervals and the elapsed source of the sets (zero values
// keep the defaults of [deltaset]). The mode is not the caller's: the store always runs its sets in
// [deltaset.TombstoneMode].
func WithTiming(cfg deltaset.Config) Option {
	return func(c *config) { c.timing = cfg }
}

// WithBackoff sets the wait before a retry of the keys that a BatchGetItem left unprocessed, by the number of the
// retry (0 is the first). The default doubles from 50 ms up to one second.
func WithBackoff(backoff func(round int) time.Duration) Option {
	return func(c *config) {
		if backoff != nil {
			c.backoff = backoff
		}
	}
}

// New returns the store of the single table of the connection named connectionName. The logger receives the lines
// about the state of a file; nil discards it. It fails with [ErrTableRefused] for a table name DynamoDB refuses and
// with [deltaset.ErrInvalidConfig] for a timing it refuses.
func New(provider Provider, connectionName string, logger *slog.Logger, opts ...Option) (*Store, error) {
	cfg := config{
		table:   dynamokey.DefaultTable,
		timeout: cloudtimeout.Default,
		backoff: defaultBackoff,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	if !storename.ValidDynamoTable(cfg.table) {
		return nil, ErrTableRefused
	}

	cfg.timing.Mode = deltaset.TombstoneMode

	group, err := deltaset.NewGroup(cfg.timing)
	if err != nil {
		return nil, fmt.Errorf("dynamostore: %w", err)
	}

	return &Store{
		provider:   provider,
		connection: connectionName,
		table:      cfg.table,
		overlap:    cfg.timing.WithDefaults().Overlap,
		timeout:    cfg.timeout,
		group:      group,
		cache:      map[string]assembled{},
		unreadable: map[string]map[string]int64{},
		empty:      map[string]bool{},
		logger:     logctx.Component(nilguard.LoggerOrDiscard(logger), componentDynamoDB),
		wait: func(ctx context.Context, round int) error {
			return ctxwait.Sleep(ctx, cfg.backoff(round))
		},
	}, nil
}

// Format implements [fmt.Formatter]: every verb prints the name of the connection and nothing else.
func (s *Store) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte("DynamoDBStore{" + s.connection + "}"))
}

// Stats is the state of the file sets the store holds, sorted by file: passes, items applied, tombstones held, the
// high water mark, whether the store clock was supplied.
func (s *Store) Stats() []deltaset.KeyStats { return s.group.Stats() }

// Retain keeps the state of the files of the keys and drops the state of every other file: its set, with the tombstones
// it holds, and the file it built, so that a file that leaves the configuration is not held (or shown by Stats) for
// good, and one that comes back starts with a full read. A key that is no key of a file is ignored. A read of a
// dropped file that is in flight finishes on the state it holds, which nothing refers to afterwards.
func (s *Store) Retain(keys []string) {
	files := make([]string, 0, len(keys))

	for _, key := range keys {
		file, ok := fileOf(key)
		if ok {
			files = append(files, file)
		}
	}

	s.group.Retain(files)

	s.mu.Lock()
	defer s.mu.Unlock()

	for file := range s.cache {
		if !slices.Contains(files, file) {
			delete(s.cache, file)
		}
	}

	for file := range s.unreadable {
		if !slices.Contains(files, file) {
			delete(s.unreadable, file)
		}
	}

	for file := range s.empty {
		if !slices.Contains(files, file) {
			delete(s.empty, file)
		}
	}
}

// fileOf is the file of a key: the key without [keySuffix].
func fileOf(key string) (string, bool) {
	name, found := strings.CutSuffix(key, keySuffix)
	if !found {
		return "", false
	}

	_, err := dynamokey.FilePK(name)

	return name, err == nil
}

// Get implements [objectstore.ObjectStore]. The answer is the flag file of the file in the table.
//
//   - The first read of a file, and the read every reconcile interval, is a Query of the whole partition with a
//     consistent read. The other reads ask the index changed for the items updated since the sync mark less the
//     overlap, then read those items consistently from the table; see [deltaset].
//   - A pass that changed nothing is [objectstore.ErrNotModified] for the held ETag (the SHA-256 of the file) without
//     building the file again. Modified is the largest update time seen.
//   - A deleted flag is a tombstone item; one removed from the table with no tombstone is seen at the next
//     reconcile read.
//   - A table that does not exist is [objectstore.ErrNotFound]; a failed read leaves the state of the file as it was.
//   - Each call has its own request timeout (see [WithRequestTimeout]); the read as a whole ends after
//     [overallFactor] of them, or with the context of the caller.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	file, ok := fileOf(req.Key)
	if !ok {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrFileRefused, Reason: objectstore.ReasonDenied}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // a table keeps no versions
	}

	cli, err := s.provider.DynamoDB(ctx, s.connection)
	if err != nil {
		// the connection is unknown or not DynamoDB: a configuration problem, not a transient one
		return objectstore.Object{}, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	}

	ctx, cancel := context.WithTimeout(logctx.With(ctx, s.logger), s.timeout*overallFactor)
	defer cancel()

	var obj objectstore.Object

	err = s.group.Pass(ctx, file, func(set *deltaset.Set) error {
		var passErr error

		obj, passErr = s.pass(ctx, set, file, &reader{
			store: s, client: cli, clock: &storeClock{}, limit: max(req.Limit, 0), pk: pkOf(file),
			known: s.knows(file, set),
		}, req)

		return passErr
	})
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return objectstore.Object{}, fmt.Errorf("read item: %w", storekit.EndedFailure(ctx))
		}

		return objectstore.Object{}, fmt.Errorf("read item: %w", err)
	}

	return obj, nil
}

// knows tells, for a flag key and the update time the index lists for it, whether the pass need not read the item: the
// set holds an item of that update time, or the item was found unreadable at that update time.
func (s *Store) knows(file string, set *deltaset.Set) func(key string, listed int64) bool {
	return func(key string, listed int64) bool {
		if held, ok := set.Held(key); ok && held == listed {
			return true
		}

		s.mu.Lock()
		defer s.mu.Unlock()

		if !s.current(file, set) {
			return false // an orphaned pass: the marks are those of the set the file has now, so read the item
		}

		at, bad := s.unreadable[file][key]

		return bad && at == listed
	}
}

// pkOf is the partition key of a file that [fileOf] accepted.
func pkOf(file string) string {
	//nolint:errcheck // file key was already validated by fileOf
	pk, _ := dynamokey.FilePK(file) // the file was checked

	return pk
}

// pass is one pass of one file: the read the plan asks for, then the answer.
func (s *Store) pass(
	ctx context.Context, set *deltaset.Set, file string, rdr *reader, req objectstore.GetRequest,
) (objectstore.Object, error) {
	res, err := s.read(ctx, set, file, rdr)
	if err != nil {
		return objectstore.Object{}, err
	}

	s.logTransitions(ctx, file, res)

	return s.answer(file, set, res, req, rdr.limit)
}

// read does the read the plan says and commits it. A delta that the set refuses (it wants a full read) is followed by
// the full read in the same pass, and so is a delta whose index is missing or refused: the flags stay current at the
// price of a full read for every pass, and the file says so (log and stats) until the index works.
func (s *Store) read(ctx context.Context, set *deltaset.Set, file string, rdr *reader) (deltaset.Result, error) {
	plan := set.Plan()

	if !plan.Full {
		got, err := rdr.delta(ctx, plan.Since)

		switch {
		case errors.Is(err, errIndexUnusable):
			s.logIndex(ctx, file, set.MarkDeltaUnavailable().Transitions)
		case err != nil:
			return deltaset.Result{}, err
		default:
			res := set.Delta(readOf(got, rdr.clock))
			if res.Outcome == deltaset.Committed {
				s.logIndex(ctx, file, res.Transitions)
				s.reportUnreadable(ctx, file, set, got, false)

				return res, nil
			}
		}
	}

	got, err := rdr.full(ctx)
	if err != nil {
		return deltaset.Result{}, err
	}

	res := set.Full(readOf(got, rdr.clock))
	s.reportLeftOut(ctx, file, set, got.notFlag)
	s.reportUnreadable(ctx, file, set, got, true)
	s.reportEmpty(ctx, file, set, got)

	return res, nil
}

// readOf is the read of the set that a harvest makes. Every read of the table is consistent (ConsistentRead on the
// Query and on the BatchGetItem), so it is the state of the region: [deltaset.Primary]. A global table replicates
// between regions with a lag that no read of one region can see, and this is the best fact there is.
func readOf(got harvest, clk *storeClock) deltaset.Read {
	now, has := clk.now()

	return deltaset.Read{Items: got.items, StoreNow: now, HasStoreNow: has, Authority: deltaset.Primary}
}

// answer builds the object of a committed pass. The file is built again only when the live content changed (or when
// no file is held: the first pass, or after a file that was refused for its size).
func (s *Store) answer(
	file string, set *deltaset.Set, res deltaset.Result, req objectstore.GetRequest, limit int64,
) (objectstore.Object, error) {
	body, etag, err := s.file(file, set, res.Changed)
	if err != nil {
		return objectstore.Object{}, err
	}

	if req.ETag == etag {
		return objectstore.Object{}, objectstore.ErrNotModified
	}

	if int64(len(body)) > limit {
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	return objectstore.Object{Bytes: body, ETag: etag, Modified: set.Modified()}, nil
}

// current reports whether set is the set the store holds for file. A pass on a set that Retain dropped (an orphan)
// finishes with its own answer and leaves nothing in the store: the file may have come back with a set of its own.
func (s *Store) current(file string, set *deltaset.Set) bool { return s.group.Current(file) == set }

func (s *Store) file(file string, set *deltaset.Set, changed bool) ([]byte, string, error) {
	s.mu.Lock()
	held, ok := s.cache[file]
	s.mu.Unlock()

	if ok && !changed && held.owner == set {
		return held.body, held.etag, nil
	}

	body, err := assemble(set.Live())
	if err != nil {
		s.mu.Lock()
		if s.current(file, set) {
			delete(s.cache, file)
		}
		s.mu.Unlock()

		return nil, "", err
	}

	sum := sha256.Sum256(body)
	held = assembled{owner: set, body: body, etag: hex.EncodeToString(sum[:])}

	s.mu.Lock()
	if s.current(file, set) {
		s.cache[file] = held
	}
	s.mu.Unlock()

	return held.body, held.etag, nil
}
