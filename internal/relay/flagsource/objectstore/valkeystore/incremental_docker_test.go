//go:build docker

package valkeystore_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// writerScript is the script of the package doc of keysync, verbatim.
const writerScript = `if ARGV[1] == "" then
  redis.call("ZREM", KEYS[2], ARGV[2]); redis.call("DEL", KEYS[1])
else
  local t = redis.call("TIME")
  redis.call("ZADD", KEYS[2], t[1] * 1000 + math.floor(t[2] / 1000), ARGV[2])
  redis.call("SET", KEYS[1], ARGV[1])
end
return 1`

const (
	raceFlags  = 10
	racePasses = 150
	raceValues = 1000
	// raceBurst is how many writes run while one pass reads. A write spoils at most one attempt of the read of a
	// batch, and the store reads a batch four times (the first attempt and the three retries of the default), so a
	// burst of three can never use up the attempts: every pass must succeed. A writer with no pause is ErrChanged by
	// design (a hot key, read again at the next poll), which a test must not require to be absent.
	raceBurst = 3
)

// scriptWrite changes a flag with the script: the key and the set of its prefix must be in one slot of a cluster.
func scriptWrite(ctx context.Context, admin *admin, prefix, name, value string) error {
	key := prefix + name
	cmd := admin.B().Eval().Script(writerScript).Numkeys(2).Key(key, keysync.SetKey(prefix)).Arg(value, key).Build()

	err := admin.Do(ctx, cmd).Error()
	if err != nil {
		return fmt.Errorf("eval: %w", err)
	}

	return nil
}

// plainWrite changes a flag with two commands, the member first and the key second (a prefix with no hash tag).
func plainWrite(ctx context.Context, admin *admin, prefix, name, value string) error {
	key, set := prefix+name, keysync.SetKey(prefix)

	var cmds []valkey.Completed

	if value == "" {
		cmds = []valkey.Completed{admin.B().Zrem().Key(set).Member(key).Build(), admin.B().Del().Key(key).Build()}
	} else {
		clock, err := admin.Do(ctx, admin.B().Time().Build()).AsIntSlice()
		if err != nil || len(clock) != 2 {
			return fmt.Errorf("time: %w", err)
		}

		score := float64(clock[0]*1000 + clock[1]/1000)
		cmds = []valkey.Completed{
			admin.B().Zadd().Key(set).ScoreMember().ScoreMember(score, key).Build(),
			admin.B().Set().Key(key).Value(value).Build(),
		}
	}

	for _, cmd := range cmds {
		err := admin.Do(ctx, cmd).Error()
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}
	}

	return nil
}

// The sorted set on a real cluster of three masters: with a hash tag in the prefix (the script of the doc) and without
// it (two commands, member first): a full read, not modified, a change found by the delta, a delete found by the count.
func TestDocker_ValkeyStore_IncrementalCluster(t *testing.T) {
	t.Parallel()

	tests := []struct {
		write  func(ctx context.Context, admin *admin, prefix, name, value string) error
		name   string
		prefix string
	}{
		{name: "hash tag, one script", prefix: "{goff}:", write: scriptWrite},
		{name: "no hash tag, two commands", prefix: "plain:", write: plainWrite},
	}

	server := segmenttest.StartCluster(t)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin := adminOn(t, server)
			write := func(name, value string) {
				t.Helper()
				require.NoError(t, tt.write(t.Context(), admin, tt.prefix, name, value))
			}

			write("alpha", flagOne)
			write("beta", flagTwo)

			store := realStore(t, server, func(cfg *valkeystore.Config) {
				cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: tt.prefix}}
			})

			first, err := read(t.Context(), store, goffKey, "")
			require.NoError(t, err)
			assert.JSONEq(t, `{"alpha":`+flagOne+`,"beta":`+flagTwo+`}`, string(first.Bytes))

			_, err = read(t.Context(), store, goffKey, first.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			write("beta", flagOne)

			changed, err := read(t.Context(), store, goffKey, first.ETag)
			require.NoError(t, err)
			assert.JSONEq(t, `{"alpha":`+flagOne+`,"beta":`+flagOne+`}`, string(changed.Bytes))

			write("alpha", "")

			gone, err := read(t.Context(), store, goffKey, changed.ETag)
			require.NoError(t, err)
			assert.JSONEq(t, `{"beta":`+flagOne+`}`, string(gone.Bytes), "a delete is found by the count")

			stats := store.Stats()
			require.Len(t, stats, 1)
			assert.Positive(t, stats[0].Stats.DeltaPasses, "the changes were found by deltas")
			assert.Equal(t, 1, stats[0].Stats.CountMismatches)
			assert.False(t, stats[0].Stats.Unreconciled)
		})
	}
}

// A member that a replicated store delivers before its key, with a score older than the sync mark by then (another
// flag changed in between), on a real server: the key that lands later with no new score is served at the next pass,
// not at the next full read.
func TestDocker_ValkeyStore_IncrementalKeyLandsAfterItsMember(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		admin := adminOn(t, server)
		require.NoError(t, plainWrite(t.Context(), admin, prefixGOFF, "alpha", flagOne))

		clock, err := admin.Do(t.Context(), admin.B().Time().Build()).AsIntSlice()
		require.NoError(t, err)
		require.Len(t, clock, 2)

		// ten minutes old: far outside the overlap of the deltas that follow
		old := float64(clock[0]*1000+clock[1]/1000) - float64((10 * time.Minute).Milliseconds())
		require.NoError(t, admin.Do(t.Context(),
			admin.B().Zadd().Key(keysync.SetKey(prefixGOFF)).ScoreMember().ScoreMember(old, prefixGOFF+"ghost").Build(),
		).Error())

		store := realStore(t, server, func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
		})

		first, err := read(t.Context(), store, goffKey, "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"alpha":`+flagOne+`}`, string(first.Bytes), "the member has no key yet")

		require.NoError(t, plainWrite(t.Context(), admin, prefixGOFF, "alpha", flagTwo))

		second, err := read(t.Context(), store, goffKey, first.ETag)
		require.NoError(t, err)
		assert.JSONEq(t, `{"alpha":`+flagTwo+`}`, string(second.Bytes))

		set(t, admin, prefixGOFF+"ghost", flagOne)

		third, err := read(t.Context(), store, goffKey, second.ETag)
		require.NoError(t, err)
		assert.JSONEq(t, `{"alpha":`+flagTwo+`,"ghost":`+flagOne+`}`, string(third.Bytes))
	})
}

// A writer that adds, rewrites and deletes flags with the script while the store reads: every pass succeeds with whole
// values, and after the writer stops, the file equals the keys within two passes, and the race left no offset, no
// suppressed mismatch and no difference.
func TestDocker_ValkeyStore_IncrementalWriterRace(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		admin := adminOn(t, server)
		store := realStore(t, server, func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
		})

		runWriterRace(t, admin, store)
	})
}

// writer changes random flags with the script, raceBurst at a time, each time that burst is called; stop returns the
// flags it left. The writer owns its map until stop has joined it. burst returns at once when the writer has ended
// with an error (stop returns it).
func startWriter(admin *admin) (func(), func() (map[string]string, error)) {
	held := map[string]string{}
	bursts := make(chan struct{})
	quit := make(chan struct{})
	dead := make(chan struct{})

	var (
		wg       sync.WaitGroup
		writeErr error
	)

	wg.Go(func() {
		defer close(dead)

		rng := rand.New(rand.NewPCG(1, 2))

		for {
			select {
			case <-quit:
				return
			case <-bursts:
			}

			for range raceBurst {
				writeErr = writeOne(admin, rng, held)
				if writeErr != nil {
					return
				}
			}
		}
	})

	burst := func() {
		select {
		case bursts <- struct{}{}:
		case <-dead:
		}
	}

	return burst, func() (map[string]string, error) {
		close(quit)
		wg.Wait()

		return held, writeErr
	}
}

// writeOne changes one random flag with the script (a delete one time in three for a flag that is there) and records
// it in held.
func writeOne(admin *admin, rng *rand.Rand, held map[string]string) error {
	name := "f" + strconv.Itoa(rng.IntN(raceFlags))
	value := fmt.Sprintf(`{"v":%d}`, rng.IntN(raceValues))

	if _, ok := held[name]; ok && rng.IntN(3) == 0 {
		value = ""
	}

	err := scriptWrite(context.Background(), admin, prefixGOFF, name, value)
	if err != nil {
		return err
	}

	if value == "" {
		delete(held, name)
	} else {
		held[name] = value
	}

	return nil
}

// runWriterRace reads while the writer works in bursts that cannot use up the attempts of a read: every pass succeeds
// and holds only whole values (no torn read). When the writer has stopped, two more passes equal the keys it left.
func runWriterRace(t *testing.T, admin *admin, store *valkeystore.Store) {
	t.Helper()

	burst, stop := startWriter(admin)

	for range racePasses {
		burst()

		got, err := read(t.Context(), store, goffKey, "")
		require.NoError(t, err)

		// a torn value (a prefix of a longer one) is no whole value of the writer
		require.NoError(t, jsonkit.Unmarshal(got.Bytes, &map[string]struct {
			V int `json:"v"`
		}{}))
	}

	held, err := stop()
	require.NoError(t, err)

	var got objectstore.Object

	for range 2 {
		got, err = read(t.Context(), store, goffKey, "")
		require.NoError(t, err)
	}

	assert.JSONEq(t, flagsJSON(held), string(got.Bytes), "the keys, within two passes of the writer stopping")

	stats := store.Stats()
	require.Len(t, stats, 1)
	assert.Zero(t, stats[0].Stats.SuppressedMismatches, "no race may space the full reads out")
	assert.False(t, stats[0].Stats.Unreconciled)
	assert.Zero(t, stats[0].Stats.CountOffset)
}

// flagsJSON is the flag file of the flags, name to value.
func flagsJSON(flags map[string]string) string {
	var out strings.Builder

	_, _ = out.WriteString("{")

	for name, value := range flags {
		if out.Len() > 1 {
			_, _ = out.WriteString(",")
		}

		_, _ = out.WriteString(strconv.Quote(name) + ":" + value)
	}

	_, _ = out.WriteString("}")

	return out.String()
}

// A string at the key of the set (a flag once called ":updated") on a real server, from a cold start: the flags are
// served, the string is no flag.
func TestDocker_ValkeyStore_IncrementalSetKeyIsString(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		admin := adminOn(t, server)
		set(t, admin, prefixGOFF+"alpha", flagOne)
		set(t, admin, keysync.SetKey(prefixGOFF), flagTwo)

		store := realStore(t, server, func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
		})

		for range 3 {
			got, err := read(t.Context(), store, goffKey, "")
			require.NoError(t, err)
			assert.JSONEq(t, `{"alpha":`+flagOne+`}`, string(got.Bytes))
		}

		stats := store.Stats()
		require.Len(t, stats, 1)
		assert.True(t, stats[0].Stats.DeltaUnavailable)
		assert.Equal(t, 3, stats[0].Stats.FullPasses)
	})
}

// A user whose ACL allows MULTI and EXEC but refuses one command of the probe, on a real server: the refusal is the
// refused probe, so the flags are served by full reads and no pass fails.
func TestDocker_ValkeyStore_IncrementalProbeRefused(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		admin := adminOn(t, server)

		set(t, admin, prefixGOFF+"alpha", flagOne)
		set(t, admin, prefixGOFF+"beta", flagTwo)

		setKey := keysync.SetKey(prefixGOFF)
		member := admin.B().Zadd().Key(setKey).ScoreMember().ScoreMember(1000, prefixGOFF+"alpha").Build()
		require.NoError(t, admin.Do(t.Context(), member).Error())

		probeCommands := []string{"zcard", "zrangebyscore", "time"}

		for _, refusedCmd := range probeCommands {
			t.Run(refusedCmd, func(t *testing.T) {
				allowed := []string{"+getrange", "+strlen", "+exists", "+scan", "+multi", "+exec"}

				for _, cmd := range probeCommands {
					if cmd != refusedCmd {
						allowed = append(allowed, "+"+cmd)
					}
				}

				user := "no" + refusedCmd
				acl := admin.B().Arbitrary("ACL", "SETUSER", user).Args(
					append([]string{"on", ">readerpw", "~goff:*", "-@all"}, allowed...)...,
				).Build()
				require.NoError(t, admin.Do(t.Context(), acl).Error())

				opt := server.ValkeyOption()
				opt.Username, opt.Password = user, "readerpw"

				store, err := valkeystore.New(&valkeystore.Config{
					Dial:      func() (valkey.Client, error) { return valkey.NewClient(opt) },
					FlagFiles: []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}},
				})
				require.NoError(t, err)

				t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

				for range 3 {
					got, readErr := read(t.Context(), store, goffKey, "")
					require.NoError(t, readErr, "a refused probe is no failed pass")
					assert.JSONEq(t, `{"alpha":`+flagOne+`,"beta":`+flagTwo+`}`, string(got.Bytes))
				}

				stats := store.Stats()
				require.Len(t, stats, 1)
				assert.True(t, stats[0].Stats.DeltaUnavailable)
				assert.Zero(t, stats[0].Stats.DeltaPasses)
			})
		}
	})
}
