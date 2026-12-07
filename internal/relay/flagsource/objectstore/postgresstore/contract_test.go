package postgresstore_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// The two files of the contract: the rows of two flag sets of one table.
const (
	contractFile  = "flags/one"
	contractOther = "flags/other"
)

// deltaEnv is the server of one contract fixture, and the elapsed source of its stores.
type deltaEnv struct {
	srv     *pgfake.Server
	elapsed time.Duration
	mu      sync.Mutex
}

func newDeltaEnv(t *testing.T) *deltaEnv {
	t.Helper()

	srv := pgfake.New(t)
	srv.Set("", table)
	srv.SetStamping("", table, pgfake.StampTrigger)

	return &deltaEnv{srv: srv}
}

func (e *deltaEnv) now() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.elapsed
}

func (e *deltaEnv) advance(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.elapsed += d
}

func (e *deltaEnv) storeOn(t *testing.T) *postgresstore.Store {
	t.Helper()

	return storeOn(t, e.srv.URI(reader, readerPW), func(cfg *postgresstore.Config) {
		cfg.Timing = deltaset.Config{Elapsed: e.now}
	})
}

// flagsetOf is the flag set of a file of the contract.
func flagsetOf(file string) string {
	if file == contractOther {
		return "other"
	}

	return "one"
}

// contractStore is the rows of one file behind the contract.
type contractStore struct {
	storetest.NoStoreCapabilities

	env  *deltaEnv
	file string
}

func (s *contractStore) Put(key, definition string, updated, _ int64) {
	s.env.srv.Upsert("", table, s.row(key, definition).At(updated))
}

func (s *contractStore) PutWithoutUpdate(key, definition string) {
	s.env.srv.Upsert("", table, s.row(key, definition))
}

func (s *contractStore) HardDelete(key string) {
	s.env.srv.Remove("", table, key, flagsetOf(s.file))
}

func (s *contractStore) Reads() int { return s.env.srv.RowsSent() }

// PutUnreadable writes a row whose config is a JSON array: no flag definition.
func (s *contractStore) PutUnreadable(key string, updated int64) bool {
	s.env.srv.Upsert("", table, pgfake.JSON(key, "[1]").InFlagset(flagsetOf(s.file)).At(updated))

	return true
}

func (s *contractStore) SetStoreNow(ms int64) bool {
	s.env.srv.SetClock(ms)

	return true
}

func (s *contractStore) row(key, definition string) pgfake.Row {
	return pgfake.JSON(key, `{"v":`+strconv.Quote(definition)+`}`).InFlagset(flagsetOf(s.file))
}

// contractAdapter reads one file through a store, as the polling engine does: it holds the ETag.
type contractAdapter struct {
	storetest.NoAdapterCapabilities

	env     *deltaEnv
	t       *testing.T
	store   *postgresstore.Store
	flags   map[string]string
	other   *contractAdapter
	file    string
	etag    string
	failing bool
}

func (*contractAdapter) Mode() deltaset.Mode { return deltaset.CountMode }

func (a *contractAdapter) Get(ctx context.Context) (map[string]string, bool, error) {
	if a.failing {
		a.env.srv.Inject(pgfake.FaultShutdown)
	}

	got, err := a.store.Get(ctx, objectstore.GetRequest{Key: a.file + ".json", ETag: a.etag, Limit: limit})

	if a.failing {
		a.env.srv.Inject(pgfake.FaultNone)

		a.failing = false
	}

	switch {
	case errors.Is(err, objectstore.ErrNotModified):
		return maps.Clone(a.flags), true, nil
	case err != nil:
		return maps.Clone(a.flags), false, err
	}

	a.flags, a.etag = decode(a.t, got.Bytes), got.ETag

	return maps.Clone(a.flags), false, nil
}

func (a *contractAdapter) Advance(d time.Duration) { a.env.advance(d) }

func (a *contractAdapter) Restart() {
	a.store = a.env.storeOn(a.t)
	a.flags, a.etag = nil, ""
}

func (a *contractAdapter) FailNextRead() { a.failing = true }

func (a *contractAdapter) Stats() deltaset.Stats {
	all := a.store.Stats()
	for i := range all {
		if all[i].Key == a.file {
			return all[i].Stats
		}
	}

	return deltaset.Stats{}
}

func (a *contractAdapter) SecondFile() (storetest.DeltaFixture, bool) {
	if a.other == nil {
		a.other = &contractAdapter{env: a.env, t: a.t, store: a.store, file: contractOther}
	}

	return fixtureOf(a.other), true
}

func fixtureOf(adapter *contractAdapter) storetest.DeltaFixture {
	return storetest.DeltaFixture{
		Adapter: adapter,
		Store:   &contractStore{env: adapter.env, file: adapter.file},
	}
}

// decode reads a flag file whose definitions are {"v": text}.
func decode(t *testing.T, body []byte) map[string]string {
	t.Helper()

	var parsed map[string]struct {
		V string `json:"v"`
	}

	require.NoError(t, json.Unmarshal(body, &parsed, jsonkit.Lenient()))

	out := make(map[string]string, len(parsed))
	for key, def := range parsed {
		out[key] = def.V
	}

	return out
}

func TestStore_DeltaContract(t *testing.T) {
	t.Parallel()

	storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
		t.Helper()

		env := newDeltaEnv(t)

		return fixtureOf(&contractAdapter{env: env, t: t, store: env.storeOn(t), file: contractFile})
	})
}
