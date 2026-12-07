package keysynctest

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The flag files of the suites: the key of each and the prefix of its flag keys.
const (
	// File and Prefix are the first flag file.
	File   = "flags.json"
	Prefix = "p:"
	// OtherFile and OtherPrefix are the second one.
	OtherFile   = "other.json"
	OtherPrefix = "o:"
	// Limit is the size limit of the reads of the suites.
	Limit = 1 << 20
)

// FlagFile is a flag file of a store.
type FlagFile struct{ Key, Prefix string }

// Store is what the suites need of a store of string keys: its object store, its stats and its Retain.
type Store struct {
	objectstore.ObjectStore

	stats  func() []deltaset.KeyStats
	retain func(keys []string)
}

// Wrap is the [Store] of a store: its Get, its Stats and its Retain.
func Wrap(store objectstore.ObjectStore, stats func() []deltaset.KeyStats, retain func(keys []string)) Store {
	return Store{ObjectStore: store, stats: stats, retain: retain}
}

// Stats is the state of the flag files of the store.
func (s Store) Stats() []deltaset.KeyStats { return s.stats() }

// Retain drops the state of the files that are not in keys.
func (s Store) Retain(keys []string) { s.retain(keys) }

// Factory makes a store over the stub, with the timing and the flag files given. The store is closed when the test
// ends.
type Factory func(t *testing.T, stub *dialtest.Stub, timing deltaset.Config, files []FlagFile) Store

// Env is the stub, the store and the elapsed source behind one suite.
type Env struct {
	Stub    *dialtest.Stub
	Store   Store
	t       *testing.T
	factory Factory
	elapsed atomic.Int64
}

// NewEnv makes an env with a store over the two flag files of the suites.
func NewEnv(t *testing.T, factory Factory) *Env {
	t.Helper()

	env := &Env{Stub: dialtest.StartStub(t, nil, nil), t: t, factory: factory}
	env.Store = rebuild(env)

	return env
}

func rebuild(e *Env) Store {
	return e.factory(
		e.t,
		e.Stub,
		deltaset.Config{Elapsed: func() time.Duration { return time.Duration(e.elapsed.Load()) }},
		[]FlagFile{{Key: File, Prefix: Prefix}, {Key: OtherFile, Prefix: OtherPrefix}},
	)
}

// Advance moves the elapsed source of the store on.
func (e *Env) Advance(d time.Duration) { e.elapsed.Add(int64(d)) }

// Get is one Get of the first flag file: the body and the ETag, or the ETag given again for an unchanged file.
func (e *Env) Get(ctx context.Context, etag string) (string, string) {
	e.t.Helper()

	got, err := e.Store.Get(ctx, objectstore.GetRequest{Key: File, ETag: etag, Limit: Limit})
	if err != nil {
		require.ErrorIs(e.t, err, objectstore.ErrNotModified)

		return "", etag
	}

	return string(got.Bytes), got.ETag
}

// FileStats is what the suites read of the stats of a flag file.
type FileStats struct {
	Full, Delta, WithoutUpdate, Mismatches, Suppressed, Offset, Unreadable int
	Unavailable, Unreconciled                                              bool
}

// Stats are the stats of the first flag file.
func (e *Env) Stats() (FileStats, bool) { return statsOf(e.Store, File) }

func statsOf(store Store, file string) (FileStats, bool) {
	all := store.Stats()

	for i := range all {
		if all[i].Key != file {
			continue
		}

		st := &all[i].Stats

		return FileStats{
			Full: st.FullPasses, Delta: st.DeltaPasses, WithoutUpdate: st.ItemsWithoutUpdate,
			Mismatches: st.CountMismatches, Suppressed: st.SuppressedMismatches, Offset: st.CountOffset,
			Unavailable: st.DeltaUnavailable, Unreconciled: st.Unreconciled, Unreadable: st.UnreadableItems,
		}, true
	}

	return FileStats{}, false
}

// Commands counts the commands of a name that the stub saw.
func Commands(stub *dialtest.Stub, name string) int {
	total := 0

	for _, args := range stub.Commands() {
		if strings.EqualFold(args[0], name) {
			total++
		}
	}

	return total
}

// jsonText is the JSON of a string value.
func jsonText(t *testing.T, text string) string {
	t.Helper()

	out, err := json.Marshal(text, jsonkit.Wire())
	require.NoError(t, err)

	return string(out)
}

// fetchOf is the FetchError of an error.
func fetchOf(err error) (*objectstore.FetchError, bool) {
	return errors.AsType[*objectstore.FetchError](err)
}
