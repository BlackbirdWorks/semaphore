package valkeystore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	replyNoPermZCard = "-NOPERM this user has no permissions to run the 'zcard' command\r\n"
	logNoSet         = "has no sorted set"
	logNoMember      = "have no member"
	logNoKey         = "sorted set and the keys differ"
	logRefused       = "refuses the commands"
	logWorks         = "the sorted set works"
	keyA             = contractPrefix + "a"
	keyB             = contractPrefix + "b"
	valA             = `{"v":1}`
	valB             = `{"v":2}`
)

// lines is a log that tests read: the text of each record, one line each.
type lines struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, err := l.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("log: %w", err)
	}

	return n, nil
}

func (l *lines) count(text string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Count(l.buf.String(), text)
}

// logged is a context whose logger writes to the returned log.
func logged(t *testing.T) (context.Context, *lines) {
	t.Helper()

	out := &lines{}

	return logctx.With(t.Context(), slog.New(slog.NewTextHandler(out, nil))), out
}

// fileStats is what the tests read of the stats of the flag file.
type fileStats struct {
	full, delta, withoutUpdate, mismatches int
	unavailable, unreconciled              bool
}

func statsOf(store *valkeystore.Store) (fileStats, bool) {
	all := store.Stats()

	for i := range all {
		if all[i].Key != contractFile {
			continue
		}

		st := &all[i].Stats

		return fileStats{
			full: st.FullPasses, delta: st.DeltaPasses, withoutUpdate: st.ItemsWithoutUpdate,
			mismatches: st.CountMismatches, unavailable: st.DeltaUnavailable, unreconciled: st.Unreconciled,
		}, true
	}

	return fileStats{}, false
}

func getFlags(ctx context.Context, t *testing.T, store *valkeystore.Store, etag string) (string, string) {
	t.Helper()

	got, err := store.Get(ctx, objectstore.GetRequest{Key: contractFile, ETag: etag, Limit: limit})
	if err != nil {
		require.ErrorIs(t, err, objectstore.ErrNotModified)

		return "", etag
	}

	return string(got.Bytes), got.ETag
}

func countCommands(stub *dialtest.Stub, name string) int {
	total := 0

	for _, args := range stub.Commands() {
		if strings.EqualFold(args[0], name) {
			total++
		}
	}

	return total
}

func TestStore_Incremental_NoSet(t *testing.T) {
	t.Parallel()

	env := newContractEnv(t)
	ctx, out := logged(t)

	env.stub.Put(keyA, valA)

	body, etag := getFlags(ctx, t, env.store, "")
	assert.JSONEq(t, `{"a":{"v":1}}`, body)
	assert.Equal(t, hashHex(body), etag, "the ETag is the hash of the file, as before the sorted set")

	getFlags(ctx, t, env.store, etag)
	getFlags(ctx, t, env.store, etag)

	stats, _ := statsOf(env.store)
	assert.True(t, stats.unavailable, "the mode is shown: every pass reads the whole file")
	assert.Equal(t, 3, stats.full)
	assert.Equal(t, 0, stats.delta)
	assert.Equal(t, 3, countCommands(env.stub, "scan"), "a scan at every pass, as before")
	assert.Equal(t, 1, out.count(logNoSet), "one line for the state, not one for each pass")

	// the writer starts to keep the set: the next pass reads in full and finds it, the one after reads a delta
	env.stub.PutMember(keysync.SetKey(contractPrefix), keyA, 1000)
	env.stub.SetTime(1_000_000)
	getFlags(ctx, t, env.store, etag)
	getFlags(ctx, t, env.store, etag)

	stats, _ = statsOf(env.store)
	assert.False(t, stats.unavailable)
	assert.Equal(t, 1, stats.delta)
	assert.Equal(t, 1, out.count(logWorks))
	assert.Equal(t, 1, out.count(logNoSet))
}

func TestStore_Incremental_Drift(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange        func(env *contractEnv)
		name           string
		wantLog        string
		wantBody       string
		wantWithout    int
		wantUnreconcil bool
		wantDelta      bool
	}{
		{
			name: "a key with no member is served and every pass reads in full",
			arrange: func(env *contractEnv) {
				env.stub.Put(keyB, valB)
			},
			wantLog: logNoMember, wantBody: `{"a":{"v":1},"b":{"v":2}}`, wantWithout: 1, wantUnreconcil: true,
		},
		{
			name: "a member with no key is not served and deltas go on",
			arrange: func(env *contractEnv) {
				env.stub.PutMember(keysync.SetKey(contractPrefix), keyB, 1000)
			},
			wantLog: logNoKey, wantBody: `{"a":{"v":1}}`, wantUnreconcil: true, wantDelta: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newContractEnv(t)
			ctx, out := logged(t)

			env.stub.Put(keyA, valA)
			env.stub.PutMember(keysync.SetKey(contractPrefix), keyA, 1000)
			env.stub.SetTime(1_000_000)
			tt.arrange(env)

			body, etag := getFlags(ctx, t, env.store, "")
			assert.JSONEq(t, tt.wantBody, body)

			getFlags(ctx, t, env.store, etag)
			getFlags(ctx, t, env.store, etag)

			stats, _ := statsOf(env.store)
			assert.Equal(t, tt.wantWithout, stats.withoutUpdate)
			assert.Equal(t, tt.wantUnreconcil, stats.unreconciled)
			assert.Equal(t, tt.wantDelta, stats.delta > 0)
			assert.Equal(t, 1, out.count(tt.wantLog), "once, not at every pass")
		})
	}
}

func TestStore_Incremental_Refused(t *testing.T) {
	t.Parallel()

	env := newContractEnv(t)
	ctx, out := logged(t)

	env.stub.Put(keyA, valA)
	env.stub.PutMember(keysync.SetKey(contractPrefix), keyA, 1000)
	env.stub.FailCommand("ZCARD", replyNoPermZCard)

	for range 3 {
		body, _ := getFlags(ctx, t, env.store, "")
		assert.JSONEq(t, `{"a":{"v":1}}`, body, "the keys are read whatever the sorted set")
	}

	stats, _ := statsOf(env.store)
	assert.True(t, stats.unavailable)
	assert.Equal(t, 1, out.count(logRefused))
}

func TestStore_Incremental_Failures(t *testing.T) {
	t.Parallel()

	env := newContractEnv(t)

	env.stub.Put(keyA, valA)
	env.stub.PutMember(keysync.SetKey(contractPrefix), keyA, 1000)

	body, etag := getFlags(t.Context(), t, env.store, "")
	require.JSONEq(t, `{"a":{"v":1}}`, body)

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := env.store.Get(ended, objectstore.GetRequest{Key: contractFile, Limit: limit})
	require.Error(t, err, "a pass that ends is a failed pass, never an empty file")

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.True(t, fetch.Retryable)

	// not JSON: the pass fails and the held file is still what the next pass compares with
	env.stub.Put(keyB, "{")
	env.stub.PutMember(keysync.SetKey(contractPrefix), keyB, 2000)

	_, err = env.store.Get(t.Context(), objectstore.GetRequest{Key: contractFile, Limit: limit})
	require.ErrorIs(t, err, valkeystore.ErrNotJSON)

	env.stub.Put(keyB, valB)

	body, _ = getFlags(t.Context(), t, env.store, etag)
	assert.JSONEq(t, `{"a":{"v":1},"b":{"v":2}}`, body)

	_, err = env.store.Get(t.Context(), objectstore.GetRequest{Key: contractFile, Limit: 3})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
}

func TestStore_Incremental_Probe(t *testing.T) {
	t.Parallel()

	env := newContractEnv(t)

	env.stub.Put(keyA, valA)
	env.stub.PutMember(keysync.SetKey(contractPrefix), keyA, 1000)

	getFlags(t.Context(), t, env.store, "")

	var got []string

	for _, args := range env.stub.Commands() {
		switch name := strings.ToLower(args[0]); name {
		case "multi", "zcard", "zrangebyscore", "time", "exec":
			got = append(got, name)
		}
	}

	assert.Equal(t, []string{"multi", "zcard", "zrangebyscore", "time", "exec"}, got,
		"the count, the members and the time of the server are one transaction")
}

func TestStore_Incremental_Retain(t *testing.T) {
	t.Parallel()

	env := newContractEnv(t)

	env.stub.Put(keyA, valA)
	env.stub.PutMember(keysync.SetKey(contractPrefix), keyA, 1000)
	getFlags(t.Context(), t, env.store, "")

	_, found := statsOf(env.store)
	require.True(t, found)

	env.store.Retain([]string{"unrelated.yaml", otherFile})

	_, found = statsOf(env.store)
	assert.False(t, found, "the state of a file that left the configuration is dropped")

	body, _ := getFlags(t.Context(), t, env.store, "")
	assert.JSONEq(t, `{"a":{"v":1}}`, body, "a file that comes back starts with a full read")
}

func TestStore_Incremental_Cluster(t *testing.T) {
	t.Parallel()

	cluster := dialtest.StartCluster(t, 3)
	node := cluster.Nodes()[0]
	setKey := keysync.SetKey(prefixGOFF)

	for i := range 12 {
		key := prefixGOFF + "f" + pad(i)
		cluster.Put(key, valA)
		node.PutMember(setKey, key, int64(1000+i))
	}

	node.SetTime(10_000)
	cluster.Nodes()[1].SetTime(10_000)
	cluster.Nodes()[2].SetTime(10_000)

	store := storeWith(t, cluster.Addresses(), func(o *valkey.ClientOption) { o.ForceSingleClient = false },
		func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
		})

	first, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)

	second, err := read(t.Context(), store, goffKey, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Empty(t, second.Bytes)

	gone := prefixGOFF + "f" + pad(3)
	cluster.Delete(gone)
	node.DropMember(setKey, gone)

	third, err := read(t.Context(), store, goffKey, first.ETag)
	require.NoError(t, err)
	assert.NotContains(t, string(third.Bytes), `"f0003"`, "a delete is seen by the count")
	assert.Contains(t, string(third.Bytes), `"f0004"`)

	for _, one := range store.Stats() {
		assert.Equal(t, 1, one.Stats.DeltaPasses)
		assert.Equal(t, 1, one.Stats.CountMismatches)
	}
}
