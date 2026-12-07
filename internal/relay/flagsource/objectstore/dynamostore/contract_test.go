package dynamostore_test

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

// contractStore is the data of one file behind the contract: the items in the fake table.
type contractStore struct {
	storetest.NoStoreCapabilities

	env  *deltaEnv
	t    *testing.T
	file string
}

func (s *contractStore) Put(key, definition string, updated, rev int64) {
	s.env.put(s.t, flagItem(s.file, key, definition, strconv.FormatInt(updated, 10), rev))
}

func (s *contractStore) PutWithoutUpdate(key, definition string) {
	s.env.put(s.t, flagItem(s.file, key, definition, "", 0))
}

func (s *contractStore) HardDelete(key string) {
	require.NoError(s.t, s.env.srv.Delete(deltaTable, `{"pk":{"S":"v1#`+s.file+`"},"sk":{"S":"flag#`+key+`"}}`))
}

func (s *contractStore) Reads() int { return s.env.spy.itemReads() }

func (s *contractStore) Tombstone(key string, updated int64) bool {
	s.env.put(s.t, tombItem(s.file, key, strconv.FormatInt(updated, 10)))

	return true
}

func (s *contractStore) PutUnreadable(key string, updated int64) bool {
	s.env.put(s.t, `{"pk":{"S":"v1#`+s.file+`"},"sk":{"S":"flag#`+key+`"},"upd":{"N":"`+
		strconv.FormatInt(updated, 10)+`"},"def":{"M":{"blob":{"B":"AAEC"}}}}`)

	return true
}

func (s *contractStore) SetStoreNow(ms int64) bool {
	s.env.srv.SetDate(time.UnixMilli(ms))

	return true
}

// contractAdapter reads one file through a store, as the polling engine does: it holds the ETag.
type contractAdapter struct {
	storetest.NoAdapterCapabilities

	env   *deltaEnv
	t     *testing.T
	store *dynamostore.Store
	flags map[string]string
	other *contractAdapter
	file  string
	etag  string
}

func (*contractAdapter) Mode() deltaset.Mode { return deltaset.TombstoneMode }

func (a *contractAdapter) Get(ctx context.Context) (map[string]string, bool, error) {
	got, err := a.store.Get(ctx, objectstore.GetRequest{Key: a.file + ".json", ETag: a.etag, Limit: bodyLimit})

	switch {
	case errors.Is(err, objectstore.ErrNotModified):
		return maps.Clone(a.flags), true, nil
	case err != nil:
		return maps.Clone(a.flags), false, err
	}

	a.flags, a.etag = decode(a.t, got.Bytes), got.ETag

	return maps.Clone(a.flags), false, nil
}

// MissesSameVersionRewrite: the delta does not read a key whose update time the set holds.
func (*contractAdapter) MissesSameVersionRewrite() bool { return true }

func (a *contractAdapter) Advance(d time.Duration) { a.env.advance(d) }

func (a *contractAdapter) Restart() {
	a.store = a.env.storeOn(a.t)
	a.flags, a.etag = nil, ""
}

func (a *contractAdapter) FailNextRead() {
	a.env.srv.Fail(dynamofakeFailure())
}

func (a *contractAdapter) PanicNextRead() bool {
	a.env.spy.setBoom()

	return true
}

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
		a.other = &contractAdapter{env: a.env, t: a.t, store: a.store, file: "other"}
	}

	return fixtureOf(a.other), true
}

func fixtureOf(adapter *contractAdapter) storetest.DeltaFixture {
	return storetest.DeltaFixture{
		Adapter: adapter,
		Store:   &contractStore{env: adapter.env, t: adapter.t, file: adapter.file},
	}
}

func TestStore_DeltaContract(t *testing.T) {
	t.Parallel()

	storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
		t.Helper()

		env := newDeltaEnv(t)

		return fixtureOf(&contractAdapter{env: env, t: t, store: env.storeOn(t), file: deltaFileKey})
	})
}
