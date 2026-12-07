package valkeystore_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The flag files of the contract: the key of each and the prefix of its flag keys.
const (
	contractFile   = "flags.json"
	contractPrefix = "p:"
	otherFile      = "other.json"
	otherPrefix    = "o:"
)

// contractEnv is the stub and the elapsed source behind the contract: one store serves both flag files.
type contractEnv struct {
	stub    *dialtest.Stub
	store   *valkeystore.Store
	t       *testing.T
	elapsed atomic.Int64
}

func newContractEnv(t *testing.T) *contractEnv {
	t.Helper()

	env := &contractEnv{stub: dialtest.StartStub(t, nil, nil), t: t}
	env.store = env.newStore()

	return env
}

func (e *contractEnv) newStore() *valkeystore.Store {
	return storeOn(e.t, e.stub.Address(), nil, func(c *valkeystore.Config) {
		c.FlagFiles = []valkeystore.FlagFile{
			{Key: contractFile, Prefix: contractPrefix}, {Key: otherFile, Prefix: otherPrefix},
		}
		c.Timing = deltaset.Config{Elapsed: func() time.Duration { return time.Duration(e.elapsed.Load()) }}
	})
}

// contractStore is the data of one flag file: string keys and their sorted set on the stub.
type contractStore struct {
	storetest.NoStoreCapabilities

	env    *contractEnv
	prefix string
}

func (s *contractStore) Put(key, definition string, updated, _ int64) {
	s.env.stub.Put(s.prefix+key, jsonText(s.env.t, definition))
	s.member(key, updated)
}

func (s *contractStore) PutWithoutUpdate(key, definition string) { s.Put(key, definition, 0, 0) }

func (s *contractStore) HardDelete(key string) {
	s.env.stub.Delete(s.prefix + key)
	s.env.stub.DropMember(keysync.SetKey(s.prefix), s.prefix+key)
}

// Reads counts the GETRANGE of the keys of the flags: the reads of the values.
func (s *contractStore) Reads() int {
	reads := 0

	for _, args := range s.env.stub.Commands() {
		if strings.EqualFold(args[0], "getrange") && strings.HasPrefix(args[1], s.prefix) {
			reads++
		}
	}

	return reads
}

func (s *contractStore) SkewCount(n int) bool {
	for i := range n {
		s.member("ghost"+pad(i), 1)
	}

	return true
}

func (s *contractStore) SetStoreNow(ms int64) bool {
	s.env.stub.SetTime(ms)

	return true
}

func (s *contractStore) member(key string, updated int64) {
	s.env.stub.PutMember(keysync.SetKey(s.prefix), s.prefix+key, updated)
}

// contractAdapter reads one flag file as the polling engine does: it holds the ETag.
type contractAdapter struct {
	storetest.NoAdapterCapabilities

	env   *contractEnv
	flags map[string]string
	other *contractAdapter
	file  string
	etag  string
}

func (*contractAdapter) Mode() deltaset.Mode { return deltaset.CountMode }

func (a *contractAdapter) Get(ctx context.Context) (map[string]string, bool, error) {
	got, err := a.env.store.Get(ctx, objectstore.GetRequest{Key: a.file, ETag: a.etag, Limit: limit})

	switch {
	case errors.Is(err, objectstore.ErrNotModified):
		return maps.Clone(a.flags), true, nil
	case err != nil:
		return maps.Clone(a.flags), false, err
	}

	var flags map[string]string

	require.NoError(a.env.t, json.Unmarshal(got.Bytes, &flags, jsonkit.Lenient()))

	a.flags, a.etag = flags, got.ETag

	return maps.Clone(a.flags), false, nil
}

func (a *contractAdapter) Advance(d time.Duration) { a.env.elapsed.Add(int64(d)) }

func (a *contractAdapter) Restart() {
	a.env.store = a.env.newStore()
	a.flags, a.etag = nil, ""
}

// FailNextRead makes the EXEC of the next probe fail: every pass starts with one.
func (a *contractAdapter) FailNextRead() {
	a.env.stub.FailCommandTimes("EXEC", replyReadOnly, 1)
}

func (a *contractAdapter) Stats() deltaset.Stats {
	all := a.env.store.Stats()
	for i := range all {
		if all[i].Key == a.file {
			return all[i].Stats
		}
	}

	return deltaset.Stats{}
}

func (a *contractAdapter) SecondFile() (storetest.DeltaFixture, bool) {
	if a.other == nil {
		a.other = &contractAdapter{env: a.env, file: otherFile}
	}

	return fixtureOf(a.other, otherPrefix), true
}

func fixtureOf(adapter *contractAdapter, prefix string) storetest.DeltaFixture {
	return storetest.DeltaFixture{Adapter: adapter, Store: &contractStore{env: adapter.env, prefix: prefix}}
}

// jsonText is the JSON of a string value.
func jsonText(t *testing.T, text string) string {
	t.Helper()

	out, err := json.Marshal(text, jsonkit.Wire())
	require.NoError(t, err)

	return string(out)
}

func TestStore_DeltaContract(t *testing.T) {
	t.Parallel()

	storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
		t.Helper()

		env := newContractEnv(t)

		return fixtureOf(&contractAdapter{env: env, file: contractFile}, contractPrefix)
	})
}
