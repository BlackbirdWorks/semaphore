//go:build docker

package redisstore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// writerScript is the script of the package doc of keysync, verbatim.
const writerSource = `if ARGV[1] == "" then
  redis.call("ZREM", KEYS[2], ARGV[2]); redis.call("DEL", KEYS[1])
else
  local t = redis.call("TIME")
  redis.call("ZADD", KEYS[2], t[1] * 1000 + math.floor(t[2] / 1000), ARGV[2])
  redis.call("SET", KEYS[1], ARGV[1])
end
return 1`

// scriptWrite changes a flag with the script: the key and the set of its prefix must be in one slot of a cluster.
func scriptWrite(ctx context.Context, admin redis.UniversalClient, prefix, name, value string) error {
	key := prefix + name

	err := redis.NewScript(writerSource).Run(ctx, admin, []string{key, keysync.SetKey(prefix)}, value, key).Err()
	if err != nil {
		return fmt.Errorf("eval: %w", err)
	}

	return nil
}

// plainWrite changes a flag with two commands, the member first and the key second (a prefix with no hash tag).
func plainWrite(ctx context.Context, admin redis.UniversalClient, prefix, name, value string) error {
	key, set := prefix+name, keysync.SetKey(prefix)

	if value == "" {
		err := admin.ZRem(ctx, set, key).Err()
		if err != nil {
			return fmt.Errorf("zrem: %w", err)
		}

		err = admin.Del(ctx, key).Err()
		if err != nil {
			return fmt.Errorf("del: %w", err)
		}

		return nil
	}

	clock, err := admin.Time(ctx).Result()
	if err != nil {
		return fmt.Errorf("time: %w", err)
	}

	err = admin.ZAdd(ctx, set, redis.Z{Score: float64(clock.UnixMilli()), Member: key}).Err()
	if err != nil {
		return fmt.Errorf("zadd: %w", err)
	}

	err = admin.Set(ctx, key, value, 0).Err()
	if err != nil {
		return fmt.Errorf("set: %w", err)
	}

	return nil
}

// The sorted set on a real cluster of three masters: with a hash tag in the prefix (the script of the doc) and without
// it (two commands, member first): a full read, not modified, a change found by the delta, a delete found by the count.
func TestDocker_RedisStore_IncrementalCluster(t *testing.T) {
	t.Parallel()

	tests := []struct {
		write  func(ctx context.Context, admin redis.UniversalClient, prefix, name, value string) error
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

			admin := redis.NewUniversalClient(server.RedisOptions())

			t.Cleanup(func() { _ = admin.Close() })

			write := func(name, value string) {
				t.Helper()
				require.NoError(t, tt.write(t.Context(), admin, tt.prefix, name, value))
			}

			write("alpha", flagOne)
			write("beta", flagTwo)

			client, isCluster := redis.NewUniversalClient(server.RedisOptions()).(*redis.ClusterClient)
			require.True(t, isCluster)

			store, err := redisstore.New(&redisstore.Config{
				Client: client, Cluster: client, FlagFiles: []redisstore.FlagFile{{Key: goffKey, Prefix: tt.prefix}},
			})
			require.NoError(t, err)

			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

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

const (
	raceFlags  = 10
	racePasses = 150
	raceValues = 1000
	// raceBurst is how many writes run while one pass reads. A write spoils at most one attempt of the read of a
	// batch, and the store reads a batch maxAttempts (5) times, so a burst of four can never use up the attempts:
	// every pass must succeed. A writer with no pause is ErrChanged by design (a hot key, read again at the next
	// poll), which a test must not require to be absent.
	raceBurst = 4
)

// validValue is a whole value of the writer: a torn read (a prefix of a longer value) has no closing brace.
var validValue = regexp.MustCompile(`^\{"v":\d+\}$`)

// A writer that adds, rewrites and deletes flags with the script while the store reads: every pass succeeds with whole
// values, and after the writer stops, the file equals the keys within two passes, and the race left no offset, no
// suppressed mismatch and no difference.
func TestDocker_RedisStore_IncrementalWriterRace(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		runWriterRace(t, adminOn(t, address), storeOn(t, address, nil, goffFile(prefixGOFF)))
	})
}

// writer changes random flags with the script, raceBurst at a time, each time that burst is called; stop returns the
// flags it left. The writer owns its map until stop has joined it. burst returns at once when the writer has ended
// with an error (stop returns it).
func startWriter(admin redis.UniversalClient) (burst func(), stop func() (map[string]string, error)) {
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

	burst = func() {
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
func writeOne(admin redis.UniversalClient, rng *rand.Rand, held map[string]string) error {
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
func runWriterRace(t *testing.T, admin redis.UniversalClient, store *redisstore.Store) {
	t.Helper()

	burst, stop := startWriter(admin)

	for range racePasses {
		burst()

		got, err := read(t.Context(), store, goffKey, "")
		require.NoError(t, err)

		var flags map[string]json.RawMessage

		require.NoError(t, json.Unmarshal(got.Bytes, &flags))

		for name, raw := range flags {
			assert.Regexp(t, validValue, string(raw), "a torn value of %s", name)
		}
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
func TestDocker_RedisStore_IncrementalSetKeyIsString(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		admin := adminOn(t, address)
		require.NoError(t, admin.Set(t.Context(), prefixGOFF+"alpha", flagOne, 0).Err())
		require.NoError(t, admin.Set(t.Context(), keysync.SetKey(prefixGOFF), flagTwo, 0).Err())

		store := storeOn(t, address, nil, goffFile(prefixGOFF))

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
func TestDocker_RedisStore_IncrementalProbeRefused(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		admin := adminOn(t, address)

		require.NoError(t, admin.Set(t.Context(), prefixGOFF+"alpha", flagOne, 0).Err())
		require.NoError(t, admin.Set(t.Context(), prefixGOFF+"beta", flagTwo, 0).Err())
		require.NoError(t, admin.ZAdd(t.Context(), keysync.SetKey(prefixGOFF),
			redis.Z{Score: 1000, Member: prefixGOFF + "alpha"}).Err())

		probeCommands := []string{"zcard", "zrangebyscore", "time"}

		for _, refusedCmd := range probeCommands {
			t.Run(refusedCmd, func(t *testing.T) {
				args := []any{aclCmd, aclSetUser, "no" + refusedCmd, "on", aclReaderPW, "~goff:*", aclNone,
					aclGetRange, aclStrlen, aclExists, aclScan, "+multi", "+exec"}

				for _, cmd := range probeCommands {
					if cmd != refusedCmd {
						args = append(args, "+"+cmd)
					}
				}

				require.NoError(t, admin.Do(t.Context(), args...).Err())

				store := storeOn(t, address, func(o *redis.UniversalOptions) {
					o.Username, o.Password = "no"+refusedCmd, aclPassword()
				}, goffFile(prefixGOFF))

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
