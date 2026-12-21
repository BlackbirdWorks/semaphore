//go:build docker

package valkeyexporter_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// answerLost is a client whose next transaction, while arm is set, is applied by the real server and then reported as
// lost: the exporter gets an error for each reply, as after a connection that broke before the answer arrived.
type answerLost struct {
	valkey.Client

	arm *atomic.Bool
}

// realEnv is a real Valkey server: the same scenarios as the fake, read back with plain commands.
func realEnv(t *testing.T, srv *segmenttest.Server) env {
	t.Helper()

	return env{
		dial: func() (valkey.Client, error) { return valkey.NewClient(srv.ValkeyOption()) },
		snapshot: func(t *testing.T, prefix string) map[string]entry {
			t.Helper()

			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)

			defer client.Close()

			return readAll(t, client, prefix)
		},
	}
}

func readAll(t *testing.T, client valkey.Client, prefix string) map[string]entry {
	t.Helper()

	keys, err := client.Do(t.Context(), client.B().Keys().Pattern(prefix+":*").Build()).AsStrSlice()
	require.NoError(t, err)

	out := map[string]entry{}

	for _, key := range keys {
		if key == prefix+":v1:retention" || strings.Contains(key, "}:m:") {
			// the retentions note and the idempotency markers are checked by their own tests
			continue
		}

		out[key] = readKey(t, client, key)
	}

	return out
}

// readKey reads one key with plain commands: the type, the content and the instant of expiry.
func readKey(t *testing.T, client valkey.Client, key string) entry {
	t.Helper()

	ctx := t.Context()

	kind, err := client.Do(ctx, client.B().Type().Key(key).Build()).ToString()
	require.NoError(t, err)

	var held entry

	switch kind {
	case "hash":
		held.Hash, err = client.Do(ctx, client.B().Hgetall().Key(key).Build()).AsIntMap()
		require.NoError(t, err)
	case "zset":
		scores, zerr := client.Do(ctx, client.B().Zrange().Key(key).Min("0").Max("-1").Withscores().Build()).
			AsZScores()
		require.NoError(t, zerr)

		held.ZSet = map[string]int64{}
		for _, member := range scores {
			held.ZSet[member.Member] = int64(member.Score)
		}
	default:
		require.Failf(t, "unexpected type", "%s is %s", key, kind)
	}

	held.ExpireAt, err = client.Do(ctx, client.B().Expiretime().Key(key).Build()).AsInt64()
	require.NoError(t, err)

	return held
}

func TestExporter_Export_RealServer(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	runScenarios(t, func(t *testing.T) env {
		t.Helper()

		return realEnv(t, srv)
	}, true)
}

func TestExporter_Export_RealServerRedis(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.RedisImage)

	runScenarios(t, func(t *testing.T) env {
		t.Helper()

		return realEnv(t, srv)
	}, true)
}

// TestExporter_Export_Cluster: every key of one flag set is in one slot, and a flush works on a cluster.
func TestExporter_Export_Cluster(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartCluster(t)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(client.Close)

	exp := &valkeyexporter.Exporter{
		Dial:      func() (valkey.Client, error) { return valkey.NewClient(srv.ValkeyOption()) },
		KeyPrefix: "u", HourlyRetention: hourlyDefault, DailyRetention: dailyDefault, LastUsedRetention: dailyDefault,
		Now: now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	used := now().Add(-time.Minute)
	sets := []string{"tenant", setBraced, setSpaced, "", "%", "}x", setUnicode}

	events := make([]exporter.ExportableEvent, 0, 2*len(sets))
	for _, set := range sets {
		events = append(events, usage(set, "f", 3, used), usage(set, "g", 4, used))
	}

	require.NoError(t, exp.Export(t.Context(), events))

	slots := map[string]int64{}

	for _, set := range sets {
		tag := map[string]string{setBraced: "a%7D:%7Bb", "": "%", "%": "%25", "}x": "%7Dx"}[set]
		if tag == "" {
			tag = set
		}

		keys := []string{
			hourKey("u", tag, used.Format(hourText)), dayKey("u", tag, used.Format(dayText)), lastKey("u", tag),
		}

		var first int64

		for i, key := range keys {
			slot, slotErr := client.Do(t.Context(), client.B().ClusterKeyslot().Key(key).Build()).AsInt64()
			require.NoError(t, slotErr)

			if i == 0 {
				first = slot
			}

			assert.Equal(t, first, slot, "%q: %s", set, key)
		}

		slots[set] = first

		counts, countErr := client.Do(t.Context(), client.B().Hgetall().Key(keys[1]).Build()).AsIntMap()
		require.NoError(t, countErr)
		assert.Equal(t, map[string]int64{"f": 3, "g": 4}, counts, set)
	}

	assert.NotEmpty(t, slots)
}

// TestExporter_Export_StoreMemory measures what the buckets cost on the real server.
func TestExporter_Export_StoreMemory(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)
	store := realEnv(t, srv)

	for _, flags := range []int{1000, 10000} {
		t.Run(strconv.Itoa(flags)+" flags", func(t *testing.T) {
			t.Parallel()

			client, err := store.dial()
			require.NoError(t, err)

			defer client.Close()

			prefix := "m" + strconv.Itoa(flags)
			exp := &valkeyexporter.Exporter{
				Dial:              store.dial,
				KeyPrefix:         prefix,
				HourlyRetention:   hourlyDefault,
				DailyRetention:    dailyDefault,
				LastUsedRetention: dailyDefault,
				Now:               now,
			}

			defer func() { assert.NoError(t, exp.Close()) }()

			used := now().Add(-time.Minute)
			events := make([]exporter.ExportableEvent, 0, flags)

			for i := range flags {
				events = append(events, usage("tenant", "feature-flag-"+strconv.Itoa(i), int64(i+1), used))
			}

			require.NoError(t, exp.Export(t.Context(), events))

			for _, key := range []string{
				hourKey(prefix, "tenant", used.Format(hourText)), dayKey(prefix, "tenant", used.Format(dayText)),
				lastKey(prefix, "tenant"),
			} {
				size, sizeErr := client.Do(context.Background(), client.B().MemoryUsage().Key(key).Build()).AsInt64()
				require.NoError(t, sizeErr)
				assert.Positive(t, size)

				t.Logf(
					"MEMORY USAGE %s: %d bytes for %d flags (%d bytes per flag)",
					key,
					size,
					flags,
					size/int64(flags),
				)
			}
		})
	}
}

// TestExporter_Export_ACLWithoutTransactions: on a real server a user that may not run MULTI (or EXEC) has no count
// applied outside a transaction. Several flushes with new records leave the store empty; once the permission is given
// back the next flush delivers every record once.
func TestExporter_Export_ACLWithoutTransactions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		deny      string
		wantClass error
		wantText  string
	}{
		{
			name:      "no MULTI",
			deny:      "-multi",
			wantClass: valkeyexporter.ErrTransactionsRefused,
			wantText:  "store replied NOPERM",
		},
		{name: "no EXEC", deny: "-exec", wantText: "store replied NOPERM"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

			admin, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)
			t.Cleanup(admin.Close)

			acl := func(rules ...string) {
				cmd := admin.B().Arbitrary("ACL", "SETUSER", "tester", "on", ">pw", "~*", "+@all").Args(rules...)
				require.NoError(t, admin.Do(t.Context(), cmd.Build()).Error())
			}

			acl(tt.deny)

			option := srv.ValkeyOption()
			option.Username, option.Password = testsecret.Decode("dGVzdGVy"), "pw"

			exp := hourOnly(env{dial: func() (valkey.Client, error) { return valkey.NewClient(option) }})

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)

			all := make([]exporter.ExportableEvent, 0, 3)

			for i := range 3 {
				all = append(all, usage("s", "a", int64(i+1), used))

				err = exp.Export(t.Context(), all)
				require.ErrorIs(t, err, valkeyexporter.ErrBatch)
				assert.Contains(t, err.Error(), tt.wantText)

				if tt.wantClass != nil {
					require.ErrorIs(t, err, tt.wantClass)
				}

				assert.Empty(t, readAll(t, admin, "p"), "flush %d: nothing is applied", i)
			}

			acl("+multi", "+exec")

			require.NoError(t, exp.Export(t.Context(), all))
			assert.Equal(t, int64(6), readAll(t, admin, "p")[hourKey("p", "s", hourOf(used))].Hash["a"], "once")
		})
	}
}

func (c answerLost) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	const probeLen = 2 // MULTI and DISCARD

	replies := c.Client.DoMulti(ctx, multi...)
	if len(multi) == probeLen || !c.arm.CompareAndSwap(true, false) {
		return replies
	}

	// the server applied the transaction above; what the exporter gets back is the failure of a dead context
	dead, cancel := context.WithCancel(ctx)
	cancel()

	return c.Client.DoMulti(dead, multi...)
}

// TestExporter_Export_RealServerLostAnswer: against a real server and a real cluster, a transaction that the server
// applied and whose answer was lost is delivered by its marker: the count is on the server once, the marker is in the
// slot of its flag set, and it has a TTL.
func TestExporter_Export_RealServerLostAnswer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		start func(t *testing.T) valkey.ClientOption
		name  string
	}{
		{name: bootstrap.ExporterValkey, start: func(t *testing.T) valkey.ClientOption {
			t.Helper()

			return segmenttest.StartServer(t, segmenttest.ValkeyImage).ValkeyOption()
		}},
		{name: "cluster", start: func(t *testing.T) valkey.ClientOption {
			t.Helper()

			return segmenttest.StartCluster(t).ValkeyOption()
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			option := tt.start(t)
			arm := &atomic.Bool{}
			arm.Store(true)

			exp := &valkeyexporter.Exporter{
				Dial: func() (valkey.Client, error) {
					client, err := valkey.NewClient(option)
					if err != nil {
						return nil, fmt.Errorf("client: %w", err)
					}

					return answerLost{Client: client, arm: arm}, nil
				},
				KeyPrefix: "u", HourlyRetention: hourlyDefault, Now: now,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			reader, err := valkey.NewClient(option)
			require.NoError(t, err)

			t.Cleanup(reader.Close)

			used := now().Add(-time.Minute)

			// the real server applied the first attempt and the answer is lost: the marker says so, nothing is repeated
			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("tenant", "f", 3, used)}))

			counts, err := reader.Do(t.Context(),
				reader.B().Hgetall().Key(hourKey("u", "tenant", used.Format(hourText))).Build()).AsIntMap()
			require.NoError(t, err)
			assert.Equal(t, map[string]int64{"f": 3}, counts, "applied once")
			assert.Zero(t, exp.Dropped())

			// KEYS answers for one node: ask every node of a cluster
			var marker []string

			for _, node := range reader.Nodes() {
				found, keysErr := node.Do(t.Context(), node.B().Keys().Pattern("u:v1:{tenant}:m:*").Build()).
					AsStrSlice()
				require.NoError(t, keysErr)

				marker = append(marker, found...)
			}

			require.Len(t, marker, 1, "one marker, in the slot of the flag set")

			ttl, err := reader.Do(t.Context(), reader.B().Ttl().Key(marker[0]).Build()).AsInt64()
			require.NoError(t, err)
			assert.Positive(t, ttl, "the marker expires")
		})
	}
}
