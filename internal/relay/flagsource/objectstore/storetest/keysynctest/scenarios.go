package keysynctest

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

// The lines of the logs that the scenarios look for, the replies of a refusing server and the values of the flags.
const (
	replyNoPermZCard = "-NOPERM this user has no permissions to run the 'zcard' command\r\n"
	logNoSet         = "has no sorted set"
	logNoMember      = "have no member"
	logNoKey         = "sorted set and the keys differ"
	logRefused       = "refuses the commands"
	logWorks         = "the sorted set works"
	logNotJSON       = "are not read"
	logJSONAgain     = "JSON again"
	keyA             = Prefix + "a"
	keyB             = Prefix + "b"
	keyC             = Prefix + "c"
	valA             = `{"v":1}`
	valB             = `{"v":2}`
	valC             = `{"v":3}`
	valA2            = `{"v":11}`
	// now is the time of the server in the crash scenarios, old the update time of the flags held before them: past
	// the overlap, so that a delta does not read them again by itself.
	now = int64(100_000_000)
	old = now - int64(10*time.Minute/time.Millisecond)
)

// seeded is an env with the flags a and b written the way a writer does, and read once in full and once as a delta.
func seeded(t *testing.T, factory Factory) (*Env, string) {
	t.Helper()

	env := NewEnv(t, factory)
	set := keysync.SetKey(Prefix)

	env.Stub.Put(keyA, valA)
	env.Stub.Put(keyB, valB)
	env.Stub.PutMember(set, keyA, old)
	env.Stub.PutMember(set, keyB, old)
	env.Stub.SetTime(now)

	body, etag := env.Get(t.Context(), "")
	require.JSONEq(t, `{"a":{"v":1},"b":{"v":2}}`, body)

	body, _ = env.Get(t.Context(), etag)
	require.Empty(t, body, "the delta of an idle set is not modified")

	return env, etag
}

// RunScenarios runs the scenarios of the sorted set of a prefix, one subtest each.
func RunScenarios(t *testing.T, factory Factory) {
	t.Helper()

	scenarios := []struct {
		run  func(t *testing.T, factory Factory)
		name string
	}{
		{scenarioNoSet, "no set"},
		{scenarioRefused, "commands refused"},
		{scenarioFailures, "failures"},
		{scenarioProbe, "the probe is one transaction"},
		{scenarioRetain, "retain"},
		{scenarioUnreadable, "a value that is no JSON"},
		{scenarioDriftKeyWithoutMember, "drift: key without member"},
		{scenarioDriftMemberWithoutKey, "drift: member without key"},
		{scenarioWriteCrash, "crash of a writer between its two commands"},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()

			sc.run(t, factory)
		})
	}
}

func scenarioNoSet(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)

	body, etag := env.Get(ctx, "")
	assert.JSONEq(t, `{"a":{"v":1}}`, body)
	assert.Equal(t, storekit.ValueHash([]byte(body)), etag, "the ETag is the hash of the file, as before the sorted set")

	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ := env.Stats()
	assert.True(t, stats.Unavailable, "the mode is shown: every pass reads the whole file")
	assert.Equal(t, 3, stats.Full)
	assert.Equal(t, 0, stats.Delta)
	assert.Equal(t, 3, Commands(env.Stub, "scan"), "a scan at every pass, as before")
	assert.Equal(t, 1, out.Count(logNoSet), "one line for the state, not one for each pass")

	// the writer starts to keep the set: the next pass reads in full and finds it, the one after reads a delta
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, 1000)
	env.Stub.SetTime(1_000_000)
	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ = env.Stats()
	assert.False(t, stats.Unavailable)
	assert.Equal(t, 1, stats.Delta)
	assert.Equal(t, 1, out.Count(logWorks))
	assert.Equal(t, 1, out.Count(logNoSet))
}

func scenarioRefused(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, 1000)
	env.Stub.FailCommand("ZCARD", replyNoPermZCard)

	for range 3 {
		body, _ := env.Get(ctx, "")
		assert.JSONEq(t, `{"a":{"v":1}}`, body, "the keys are read whatever the sorted set")
	}

	stats, _ := env.Stats()
	assert.True(t, stats.Unavailable)
	assert.Equal(t, 1, out.Count(logRefused))
}

func scenarioFailures(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, 1000)

	body, _ := env.Get(t.Context(), "")
	require.JSONEq(t, `{"a":{"v":1}}`, body)

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := env.Store.Get(ended, objectstore.GetRequest{Key: File, Limit: Limit})
	require.Error(t, err, "a pass that ends is a failed pass, never an empty file")

	fetch, ok := fetchOf(err)
	require.True(t, ok)
	assert.True(t, fetch.Retryable)

	_, err = env.Store.Get(t.Context(), objectstore.GetRequest{Key: File, Limit: 3})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
}

func scenarioProbe(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, 1000)

	env.Get(t.Context(), "")

	var got []string

	for _, args := range env.Stub.Commands() {
		switch name := strings.ToLower(args[0]); name {
		case "multi", "zcard", "zrangebyscore", "time", "exec":
			got = append(got, name)
		}
	}

	assert.Equal(t, []string{"multi", "zcard", "zrangebyscore", "time", "exec"}, got,
		"the count, the members and the time of the server are one transaction")
}

func scenarioRetain(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, 1000)
	env.Get(t.Context(), "")

	_, found := env.Stats()
	require.True(t, found)

	env.Store.Retain([]string{"unrelated.yaml", OtherFile})

	_, found = env.Stats()
	assert.False(t, found, "the state of a file that left the configuration is dropped")

	body, _ := env.Get(t.Context(), "")
	assert.JSONEq(t, `{"a":{"v":1}}`, body, "a file that comes back starts with a full read")
}

// scenarioUnreadable: a value that is no JSON keeps the held definition, one warning with a count, one line when it is
// repaired; and the content of the value is in no log.
func scenarioUnreadable(t *testing.T, factory Factory) {
	t.Helper()

	env, etag := seeded(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, "{PLANTED-FLAG-CONTENT")
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, now)

	body, _ := env.Get(ctx, etag)
	assert.Empty(t, body, "the held definition of the flag stays served")
	assert.Equal(t, 1, out.Count(logNotJSON))

	env.Get(ctx, etag)
	assert.Equal(t, 1, out.Count(logNotJSON), "once for the state, not once for each pass")

	env.Stub.Put(keyA, valA2)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, now+1)

	body, _ = env.Get(ctx, etag)
	assert.JSONEq(t, `{"a":{"v":11},"b":{"v":2}}`, body)
	assert.Equal(t, 1, out.Count(logJSONAgain))
	assert.NotContains(t, out.Text(), "PLANTED")

	stats, _ := env.Stats()
	assert.False(t, stats.Unreconciled, "an unreadable item is not a missing one")
}

func scenarioDriftKeyWithoutMember(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, 1000)
	env.Stub.SetTime(1_000_000)
	env.Stub.Put(keyB, valB)

	body, etag := env.Get(ctx, "")
	assert.JSONEq(t, `{"a":{"v":1},"b":{"v":2}}`, body)

	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ := env.Stats()
	assert.Equal(t, 1, stats.WithoutUpdate)
	assert.True(t, stats.Unreconciled)
	assert.Zero(t, stats.Delta, "every pass is a full read")
	assert.Equal(t, 1, out.Count(logNoMember), "once, not at every pass")
}

func scenarioDriftMemberWithoutKey(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, 1000)
	env.Stub.SetTime(1_000_000)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyB, 1000)

	body, etag := env.Get(ctx, "")
	assert.JSONEq(t, `{"a":{"v":1}}`, body)

	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ := env.Stats()
	assert.Zero(t, stats.WithoutUpdate)
	assert.True(t, stats.Unreconciled)
	assert.Positive(t, stats.Delta, "deltas go on with a constant offset")
	assert.Equal(t, 1, out.Count(logNoKey), "once, not at every pass")
}

// scenarioWriteCrash is each state a writer without a script leaves when it stops between its two commands, and the
// order the package documents (the member first, the key second: write ZADD then SET, delete ZREM then DEL) against the other order.
func scenarioWriteCrash(t *testing.T, factory Factory) {
	t.Helper()

	set := keysync.SetKey(Prefix)

	tests := []struct {
		arrange func(env *Env)
		// finish is the command the writer would have sent next.
		finish         func(env *Env)
		name           string
		wantBody       string
		wantAfterBody  string
		wantFullGrowth bool
		wantStale      bool
	}{
		{
			name: "write, safe order: ZADD done, SET not (new flag): not served, heals when SET comes",
			arrange: func(env *Env) {
				env.Stub.PutMember(set, keyC, now)
			},
			finish:        func(env *Env) { env.Stub.Put(keyC, valC) },
			wantBody:      "",
			wantAfterBody: `{"a":{"v":1},"b":{"v":2},"c":{"v":3}}`,
		},
		{
			name: "write, safe order: ZADD done, SET not (rewrite): the old value stays, SET soon after is seen",
			arrange: func(env *Env) {
				env.Stub.PutMember(set, keyA, now)
			},
			finish:        func(env *Env) { env.Stub.Put(keyA, valA2) },
			wantBody:      "",
			wantAfterBody: `{"a":{"v":11},"b":{"v":2}}`,
		},
		{
			name: "write, safe order: SET after more than the overlap is seen at the backstop only",
			arrange: func(env *Env) {
				env.Stub.PutMember(set, keyA, now)
				env.Get(t.Context(), "")
				env.Stub.SetTime(now + int64(10*time.Minute/time.Millisecond))
			},
			finish:        func(env *Env) { env.Stub.Put(keyA, valA2) },
			wantBody:      "",
			wantAfterBody: `{"a":{"v":11},"b":{"v":2}}`,
			wantStale:     true,
		},
		{
			name: "write, other order: SET done, ZADD not (rewrite): stale until the backstop",
			arrange: func(env *Env) {
				env.Stub.Put(keyA, valA2)
			},
			finish:        func(env *Env) {},
			wantBody:      "",
			wantAfterBody: `{"a":{"v":11},"b":{"v":2}}`,
			wantStale:     true,
		},
		{
			name: "write, other order: SET done, ZADD not (new flag): not seen by a delta, served at the backstop",
			arrange: func(env *Env) {
				env.Stub.Put(keyC, valC)
			},
			finish:        func(env *Env) {},
			wantBody:      "",
			wantAfterBody: `{"a":{"v":1},"b":{"v":2},"c":{"v":3}}`,
			wantStale:     true,
		},
		{
			name: "delete, safe order: ZREM done, DEL not: the flag stays served, every pass is a full read",
			arrange: func(env *Env) {
				env.Stub.DropMember(set, keyB)
			},
			finish:         func(env *Env) { env.Stub.Delete(keyB) },
			wantBody:       "",
			wantAfterBody:  `{"a":{"v":1}}`,
			wantFullGrowth: true,
		},
		{
			name: "delete, other order: DEL done, ZREM not: the flag stays served until ZREM comes",
			arrange: func(env *Env) {
				env.Stub.Delete(keyB)
			},
			finish:        func(env *Env) { env.Stub.DropMember(set, keyB) },
			wantBody:      "",
			wantAfterBody: `{"a":{"v":1}}`,
		},
		{
			name: "delete, other order: DEL done, ZREM never comes: the flag is gone at the backstop",
			arrange: func(env *Env) {
				env.Stub.Delete(keyB)
			},
			finish:        func(env *Env) {},
			wantBody:      "",
			wantAfterBody: `{"a":{"v":1}}`,
			wantStale:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, etag := seeded(t, factory)

			tt.arrange(env)

			body, etag2 := env.Get(t.Context(), etag)
			assert.Equal(t, strings.ReplaceAll(tt.wantBody, " ", ""), strings.ReplaceAll(body, " ", ""), "after the crash")

			if body != "" {
				etag = etag2
			}

			before, _ := env.Stats()

			env.Get(t.Context(), etag)
			env.Get(t.Context(), etag)

			after, _ := env.Stats()
			assert.Equal(t, tt.wantFullGrowth, after.Full-before.Full == 2, "a full read at every pass while it lasts")

			tt.finish(env)

			body, _ = env.Get(t.Context(), etag)

			if tt.wantStale {
				assert.Empty(t, body, "the write is not seen by a delta")

				env.Advance(deltaset.DefaultBackstopEvery)

				body, _ = env.Get(t.Context(), etag)
			}

			if tt.wantAfterBody == "" {
				assert.Empty(t, body)
			} else {
				assert.JSONEq(t, tt.wantAfterBody, body)
			}
		})
	}
}
