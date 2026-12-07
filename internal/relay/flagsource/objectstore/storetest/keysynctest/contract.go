package keysynctest

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// replyReadOnly is a server error that the clients do not retry: the fault of the failed read.
const replyReadOnly = "-READONLY You can't write against a read only replica.\r\n"

// store is the data of one flag file: string keys and their sorted set on the stub.
type store struct {
	storetest.NoStoreCapabilities

	env    *Env
	prefix string
}

func (s *store) Put(key, definition string, updated, _ int64) {
	s.env.Stub.Put(s.prefix+key, jsonText(s.env.t, definition))
	s.member(key, updated)
}

func (s *store) PutWithoutUpdate(key, definition string) { s.Put(key, definition, 0, 0) }

func (s *store) HardDelete(key string) {
	s.env.Stub.Delete(s.prefix + key)
	s.env.Stub.DropMember(keysync.SetKey(s.prefix), s.prefix+key)
}

// Reads counts the GETRANGE of the keys of the flags: the reads of the values.
func (s *store) Reads() int {
	reads := 0

	for _, args := range s.env.Stub.Commands() {
		if strings.EqualFold(args[0], "getrange") && strings.HasPrefix(args[1], s.prefix) {
			reads++
		}
	}

	return reads
}

func (s *store) SkewCount(n int) bool {
	for i := range n {
		s.member(fmt.Sprintf("ghost%04d", i), 1)
	}

	return true
}

func (s *store) SetStoreNow(ms int64) bool {
	s.env.Stub.SetTime(ms)

	return true
}

// PutUnreadable writes a value that is no JSON.
func (s *store) PutUnreadable(key string, updated int64) bool {
	s.env.Stub.Put(s.prefix+key, "{not json")
	s.member(key, updated)

	return true
}

func (s *store) member(key string, updated int64) {
	s.env.Stub.PutMember(keysync.SetKey(s.prefix), s.prefix+key, updated)
}

// adapter reads one flag file as the polling engine does: it holds the ETag.
type adapter struct {
	storetest.NoAdapterCapabilities

	env   *Env
	flags map[string]string
	other *adapter
	file  string
	etag  string
}

func (*adapter) Mode() deltaset.Mode { return deltaset.CountMode }

func (a *adapter) Get(ctx context.Context) (map[string]string, bool, error) {
	got, err := a.env.Store.Get(ctx, objectstore.GetRequest{Key: a.file, ETag: a.etag, Limit: Limit})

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

func (a *adapter) Advance(d time.Duration) { a.env.Advance(d) }

func (a *adapter) Restart() {
	a.env.Store = a.env.newStore()
	a.flags, a.etag = nil, ""
}

// FailNextRead makes the EXEC of the next probe fail: every pass starts with one.
func (a *adapter) FailNextRead() { a.env.Stub.FailCommandTimes("EXEC", replyReadOnly, 1) }

func (a *adapter) Stats() deltaset.Stats {
	all := a.env.Store.Stats()
	for i := range all {
		if all[i].Key == a.file {
			return all[i].Stats
		}
	}

	return deltaset.Stats{}
}

func (a *adapter) SecondFile() (storetest.DeltaFixture, bool) {
	if a.other == nil {
		a.other = &adapter{env: a.env, file: OtherFile}
	}

	return fixtureOf(a.other, OtherPrefix), true
}

func fixtureOf(a *adapter, prefix string) storetest.DeltaFixture {
	return storetest.DeltaFixture{Adapter: a, Store: &store{env: a.env, prefix: prefix}}
}

// RunContract runs the delta contract of the stores over the stub, in count mode.
func RunContract(t *testing.T, factory Factory) {
	t.Helper()

	storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
		t.Helper()

		return fixtureOf(&adapter{env: NewEnv(t, factory), file: File}, Prefix)
	})
}
