package directsource_test

import (
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/ratelimit"
)

func sourceSpec() directsource.SourceSpec {
	return directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix}
}

// A prefix entry that is too big, that the store refuses to list, or that is one of too many is a problem of that flag
// set file only: the round succeeds, the other flag set is served.
func TestSource_Get_EntryPrefixIsContentOfOneFile(t *testing.T) {
	t.Parallel()

	many := map[string]string{}
	for i := range 1100 {
		many[fmt.Sprintf("big/k%04d.txt", i)] = "x"
	}

	// 1001 keys, one of them a flag file: it passes the store, and is more than the cap of 1000 keys
	exact := map[string]string{"exact/f.yaml": flagFile(3)}
	for i := range 1000 {
		exact[fmt.Sprintf("exact/k%04d.txt", i)] = "x"
	}

	var prefixes strings.Builder
	for i := range 17 {
		fmt.Fprintf(&prefixes, "  - {prefix: dir%02d/}\n", i)
	}

	tests := []struct {
		denied      map[string]bool
		retry       map[string]bool
		extra       map[string]string
		name        string
		bad         string
		wantInvalid string
		big         bool
	}{
		{name: "a listing that fails now", bad: "  - {prefix: later/}\n", retry: map[string]bool{"later/": true},
			wantInvalid: "cannot list a prefix now"},
		{name: "1001 keys of which one is a flag file", bad: "  - {prefix: exact/}\n", extra: exact,
			wantInvalid: "more than 1000 keys"},
		{name: "too many keys", bad: "  - {prefix: big}\n", big: true, wantInvalid: "more than 1000 keys"},
		{name: "a denied listing", bad: "  - {prefix: secret/}\n", denied: map[string]bool{"secret/": true},
			wantInvalid: "refuses to list"},
		{name: "too many prefix entries", bad: prefixes.String(), wantInvalid: "more than 16 prefix entries"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := map[string]string{
				setsPrefix + "good.yaml": setA, setsPrefix + "bad.yaml": "apiKeys: [bad-key]\nflags:\n" + tt.bad,
				fileA: flagFile(1),
			}

			if tt.big {
				maps.Copy(files, many)
			}

			maps.Copy(files, tt.extra)

			store := newMemStore(files)
			store.deniedList, store.retryList = tt.denied, tt.retry
			src := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

			_, err := round(src, "")
			require.NoError(t, err)

			status := src.Status()
			assert.Equal(t, 1, status.FlagSets)
			require.Len(t, status.Invalid, 1)
			assert.Contains(t, status.Invalid[0].File, "bad.yaml")
			assert.Contains(t, status.Invalid[0].Reason, tt.wantInvalid)

			if tt.big {
				assert.Equal(t, 1001, store.limitOf("big/"), "an entry prefix is listed with the cap plus one")
			}
		})
	}
}

// A name or an API key that its file released is held for that file: another file that claims it is invalid until the
// grace is over, and the same file gets it back at once.
func TestSource_Get_ClaimGrace(t *testing.T) {
	t.Parallel()

	prod := setProd
	evil := "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"
	prodKey := setsPrefix + "prod.yaml"
	evilKey := setsPrefix + "a-evil.yaml"

	tests := []struct {
		name       string
		wantServed string
		wantReason string
		grace      time.Duration
		after      time.Duration
		restore    bool
	}{
		{name: "held, the owner returns", grace: 10 * time.Minute, after: 5 * time.Minute, restore: true,
			wantServed: "prod.yaml", wantReason: "is already used by src/flagsets/prod.yaml"},
		{name: "held, the owner stays away", grace: 10 * time.Minute, after: 5 * time.Minute,
			wantServed: "", wantReason: "is held for src/flagsets/prod.yaml until"},
		{name: "free after the grace", grace: 10 * time.Minute, after: 11 * time.Minute,
			wantServed: "a-evil.yaml"},
		{name: "grace off", grace: 0, after: 0, wantServed: "a-evil.yaml"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newFakeClock()
			store := newMemStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), prodKey: prod})
			src := newSourceWith(t, map[string]*memStore{connSrc: store}, func(cfg *directsource.Config) {
				cfg.ClaimGrace, cfg.Now = tt.grace, clk.Now
			}, sourceSpec())

			_, err := round(src, "")
			require.NoError(t, err)

			store.put(evilKey, evil)
			store.remove(prodKey)

			_, err = round(src, "")
			require.NoError(t, err)

			if tt.after > 0 {
				clk.Advance(tt.after)
			}

			if tt.restore {
				store.put(prodKey, prod)
			}

			_, err = round(src, "")
			require.NoError(t, err)

			status := src.Status()

			switch tt.wantServed {
			case "":
				assert.Zero(t, status.FlagSets)
			default:
				assert.Equal(t, 1, status.FlagSets)
			}

			var reasons []string

			for _, problem := range status.Invalid {
				reasons = append(reasons, problem.File+" "+problem.Reason)
				assert.NotContains(t, problem.Reason, "real-key")
			}

			joined := strings.Join(reasons, "\n")

			if tt.wantReason == "" {
				assert.Empty(t, status.Invalid)

				return
			}

			assert.Contains(t, joined, tt.wantReason)

			if tt.wantServed != "" {
				assert.NotContains(t, joined, tt.wantServed+" ")
			}
		})
	}
}

// After a restart, a flag set whose flag file is refused in the first round keeps what it served before the restart.
func TestSource_Get_RestartKeepsLastGood(t *testing.T) {
	t.Parallel()

	files := map[string]string{setOneKey: setA, fileA: flagFile(1)}
	store := newMemStore(files)
	first := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

	held, err := round(first, "")
	require.NoError(t, err)

	restored := restoredOf(t, first, store, held)

	store.denied = map[string]bool{fileA: true}

	restarted := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())
	restarted.Seed(restored)

	_, err = round(restarted, held.ETag)
	require.ErrorIs(t, err, manifestreader.ErrNotModified)

	status := restarted.Status()
	assert.Equal(t, 1, status.FlagSets)
	require.Len(t, status.Invalid, 1)
	assert.True(t, status.Invalid[0].KeptPrevious)
}

// A contested name or key tells which two objects contest it, and never the API key.
func TestSource_Get_ContestNamesBothFiles(t *testing.T) {
	t.Parallel()

	var logs syncLog

	store := newMemStore(map[string]string{
		setsPrefix + "one.yaml": setProd,
		setsPrefix + "two.yaml": "name: other\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n",
		fileA:                   flagFile(1), fileB: flagFile(2),
	})
	src := newSourceWith(t, map[string]*memStore{connSrc: store}, func(cfg *directsource.Config) {
		cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	}, sourceSpec())

	_, err := round(src, "")
	require.NoError(t, err)

	status := src.Status()
	require.Len(t, status.Invalid, 2)

	for _, problem := range status.Invalid {
		assert.Contains(t, problem.Reason, "src/flagsets/one.yaml and src/flagsets/two.yaml")
		assert.Contains(t, problem.Reason, "[REDACTED]")
		assert.NotContains(t, problem.Reason, "real-key")
	}

	assert.NotContains(t, logs.String(), "real-key")
	assert.Contains(t, logs.String(), "src/flagsets/two.yaml")
}

// The text of a flag set file that an error repeats is quoted, short, and free of control characters.
func TestSource_Get_ShownTextIsBounded(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", 200)

	tests := []struct {
		name      string
		connValue string
		wantNot   string
	}{
		{name: "control characters", connValue: `"x\u0001\u001b[31my"`, wantNot: "\x1b"},
		{name: "long", connValue: long, wantNot: long},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{
				setsPrefix + "bad.yaml": "apiKeys: [k]\nflags:\n  - {connection: " + tt.connValue + ", key: flags/a.yaml}\n",
			})
			src := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

			_, err := round(src, "")
			require.NoError(t, err)

			status := src.Status()
			require.Len(t, status.Invalid, 1)
			assert.NotContains(t, status.Invalid[0].Reason, tt.wantNot)
			assert.Contains(t, status.Invalid[0].Reason, `not one of the connections`)
			assert.Less(t, len(status.Invalid[0].Reason), 200)
		})
	}
}

// A flag file that is missing is not asked for in every round: the wait doubles, a changed flag set file asks again,
// and a listing of the round that does not have the key means no request at all.
func TestSource_Get_MissingFlagFile(t *testing.T) {
	t.Parallel()

	missing := "flags/missing.yaml"

	t.Run("backoff", func(t *testing.T) {
		t.Parallel()

		store := newMemStore(map[string]string{
			setOneKey: "apiKeys: [k]\nflags:\n  - {key: " + missing + "}\n",
		})
		src := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

		for range 7 {
			_, err := round(src, "")
			require.NoError(t, err)
		}

		assert.Equal(t, 3, store.getsOf(missing), "asked in rounds 1, 3 and 7")

		store.put(fileA, flagFile(1))
		store.put(missing, flagFile(2))

		for range 8 {
			_, err := round(src, "")
			require.NoError(t, err)
		}

		assert.Equal(t, 1, src.Status().FlagSets, "it is found again once the wait is over")

		// a changed flag set file asks again at once
		store.remove(missing)
		store.put(setOneKey, "apiKeys: [k2]\nflags:\n  - {key: "+missing+"}\n")

		before := store.getsOf(missing)
		_, err := round(src, "")
		require.NoError(t, err)
		assert.Greater(t, store.getsOf(missing), before)
	})

	// the flag file is asked for in rounds 1 and 3, and then not before round 7: a change of the flag set file that
	// names it inside that wait is asked for at once, no change is not
	tests := []struct {
		name        string
		changeNamer bool
		wantAsked   bool
	}{
		{name: "the naming file changed inside the wait", changeNamer: true, wantAsked: true},
		{name: "the naming file did not change", wantAsked: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{
				setOneKey: "apiKeys: [k]\nflags:\n  - {key: " + missing + "}\n",
			})
			src := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

			for range 4 {
				_, err := round(src, "")
				require.NoError(t, err)
			}

			assert.Equal(t, 2, store.getsOf(missing), "asked in rounds 1 and 3")

			if tt.changeNamer {
				store.put(setOneKey, "apiKeys: [k2]\nflags:\n  - {key: "+missing+"}\n")
			}

			_, err := round(src, "")
			require.NoError(t, err)

			want := 2
			if tt.wantAsked {
				want = 3
			}

			assert.Equal(t, want, store.getsOf(missing))
		})
	}

	t.Run("listing", func(t *testing.T) {
		t.Parallel()

		store := newMemStore(map[string]string{
			setOneKey: "apiKeys: [k]\nflags:\n  - {prefix: flags/}\n  - {key: " + missing + "}\n",
			fileA:     flagFile(1),
		})
		src := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

		_, err := round(src, "")
		require.NoError(t, err)

		assert.Zero(t, store.getsOf(missing))
		require.Len(t, src.Status().Invalid, 1)
		assert.Contains(t, src.Status().Invalid[0].Reason, "does not exist")
	})
}

// A limit on the connection refuses the request over it: its flag set keeps its last good version and is served again
// once the rate allows, and a source listing that is refused keeps the previous generation.
func TestSource_Get_RequestRateLimit(t *testing.T) {
	t.Parallel()

	build := func(t *testing.T, store *memStore, clk *fakeClock, perSecond int) *directsource.Source {
		t.Helper()

		limited, lister := ratelimit.Wrap(connSrc, perSecond, store, store, clk.Now)
		src, err := directsource.New(&directsource.Config{
			Backends: map[string]directsource.Backend{connSrc: {Store: limited, Lister: lister}},
			Spec:     directsource.Spec{Sources: []directsource.SourceSpec{sourceSpec()}}, Concurrency: 1,
		})
		require.NoError(t, err)

		return src
	}

	t.Run("unset", func(t *testing.T) {
		t.Parallel()

		store := newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1)})
		src := build(t, store, newFakeClock(), 0)

		for range 20 {
			_, err := round(src, "")
			require.NoError(t, err)
		}

		assert.Empty(t, src.Status().LastError)
		assert.Equal(t, 1, src.Status().FlagSets)
	})

	t.Run("an item over the limit fails and recovers", func(t *testing.T) {
		t.Parallel()

		clk := newFakeClock()
		store := newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1)})
		// the first round is a list and two reads; the second one is a list and one read, and the read is the fifth
		src := build(t, store, clk, 4)

		first, err := round(src, "")
		require.NoError(t, err)
		assert.Equal(t, 1, src.Status().FlagSets)

		store.put(fileA, flagFile(2))

		_, err = round(src, first.ETag)
		require.ErrorIs(t, err, manifestreader.ErrNotModified)

		status := src.Status()
		require.NotEmpty(t, status.Invalid)
		assert.Contains(t, status.Invalid[0].Reason, `connection "src" allows 4 requests per second`)
		assert.True(t, status.Invalid[0].KeptPrevious)

		// a second later the rate allows it
		clk.Advance(2 * time.Second)

		next, err := round(src, first.ETag)
		require.NoError(t, err)
		assert.EqualValues(t, 2, decode(t, next).Generation)
		assert.Empty(t, src.Status().Invalid)
	})

	t.Run("a refused source listing keeps the generation", func(t *testing.T) {
		t.Parallel()

		clk := newFakeClock()
		store := newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1)})
		src := build(t, store, clk, 3)

		first, err := round(src, "")
		require.NoError(t, err)

		// the bucket is empty, so the listing is refused
		_, err = round(src, first.ETag)
		require.ErrorIs(t, err, manifestreader.ErrNotModified)
		assert.Contains(t, src.Status().LastError, "request rate limit reached")
		assert.EqualValues(t, 1, src.Status().Generation)
	})
}
