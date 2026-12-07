package redisexporter_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

var errDial = errors.New("dial refused")

// now is the one instant of the tests, the clock of every exporter.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

func usage(set, flag string, count int64, lastUsed time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(set, flag, count, lastUsed, lastUsed.Add(-time.Minute), lastUsed)
}

// upper spells the command word and the GT option of the commands in upper case: go-redis sends them in lower case,
// the valkey client in upper case. Keys, members and numbers are left as they are.
func upper(commands []string) []string {
	out := make([]string, len(commands))

	for i, command := range commands {
		name, rest, _ := strings.Cut(command, " ")
		key, args, _ := strings.Cut(rest, " ")
		out[i] = strings.ToUpper(name) + " " + key + " " + strings.Replace(args, "gt ", "GT ", 1)
	}

	return out
}

// dialTo is a Dial of a go-redis client on the fake (a RESP server).
func dialTo(fake *valkeyfake.Store) func() (redis.UniversalClient, error) {
	return func() (redis.UniversalClient, error) {
		return redis.NewUniversalClient(&redis.UniversalOptions{
			Addrs: []string{fake.Addr()}, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
		}), nil
	}
}

func TestExporter_Export_Commands(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, now)
	exp := &redisexporter.Exporter{
		Dial: dialTo(fake), KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour,
		LastUsedRetention: 2 * time.Hour, Now: now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	last := now().Add(-30 * time.Second)
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 5, last)}))

	itoa := func(n int64) string { return strconv.FormatInt(n, 10) }
	hourBucket, dayBucket := last.Format("2006-01-02T15"), last.Format("2006-01-02")

	assert.Equal(t, []string{
		"HINCRBY p:v1:{s}:d:" + dayBucket + " f 5",
		"EXPIREAT p:v1:{s}:d:" + dayBucket + " " + itoa(last.Truncate(24*time.Hour).Add(26*time.Hour).Unix()),
		"HINCRBY p:v1:{s}:h:" + hourBucket + " f 5",
		"EXPIREAT p:v1:{s}:h:" + hourBucket + " " + itoa(last.Truncate(time.Hour).Add(2*time.Hour).Unix()),
		"ZADD p:v1:{s}:last GT " + itoa(last.Unix()) + " f",
		"ZREMRANGEBYSCORE p:v1:{s}:last -inf (" + itoa(now().Add(-2*time.Hour).Unix()),
		"EXPIREAT p:v1:{s}:last " + itoa(now().Add(2*time.Hour).Unix()),
	}, upper(fake.Commands()))
}

// A Redis exporter and a Valkey exporter write the same keys and values, whatever the settings: a reader of one
// reads what the other wrote on one server.
func TestExporter_Export_SameKeysAsValkeyExporter(t *testing.T) {
	t.Parallel()

	// the flag sets of the events: a, "b b" and "}{"
	flagSets := []string{"a", "b b", "}{"}

	recent := now().Add(-30 * time.Second)
	events := []exporter.ExportableEvent{
		usage("a", "x", 1, recent), usage("a", "x", 2, recent.Add(-3*time.Hour)), usage("a", "y", 4, recent),
		usage("b b", "x", 8, recent), usage("}{", "z", 3, recent.Add(-48*time.Hour)),
	}

	tests := []struct {
		name                  string
		prefix                string
		hourly, daily, retain time.Duration
	}{
		{name: "defaults", hourly: time.Hour, daily: 24 * time.Hour, retain: 48 * time.Hour},
		{name: "prefix", prefix: "acme", daily: time.Hour, retain: time.Hour},
		{name: "never prune", prefix: "q", hourly: 2 * time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			redisFake, valkeyFake := valkeyfake.Start(t, now), valkeyfake.Start(t, now)

			viaRedis := &redisexporter.Exporter{
				Dial: dialTo(redisFake), KeyPrefix: tt.prefix, HourlyRetention: tt.hourly, DailyRetention: tt.daily,
				LastUsedRetention: tt.retain, Now: now,
			}
			viaValkey := &valkeyexporter.Exporter{
				Dial: func() (valkey.Client, error) {
					return valkey.NewClient(valkey.ClientOption{
						InitAddress: []string{valkeyFake.Addr()}, DisableCache: true, DisableRetry: true,
						ForceSingleClient: true,
					})
				},
				KeyPrefix: tt.prefix, HourlyRetention: tt.hourly, DailyRetention: tt.daily,
				LastUsedRetention: tt.retain, Now: now,
			}

			t.Cleanup(func() {
				assert.NoError(t, viaRedis.Close())
				assert.NoError(t, viaValkey.Close())
			})

			require.NoError(t, viaRedis.Export(t.Context(), events))
			require.NoError(t, viaValkey.Export(t.Context(), events))

			assert.NotEmpty(t, valkeyFake.Snapshot())
			// the Valkey exporter also writes an idempotency marker for each flag set (the Redis one does not)
			assert.Equal(t, withoutMarkerKeys(t, valkeyFake.Snapshot(), tt.prefix, flagSets), redisFake.Snapshot())
			assert.Equal(
				t,
				upper(withoutMarkerCommands(t, valkeyFake.Commands(), len(flagSets))),
				upper(redisFake.Commands()),
			)
		})
	}
}

// A batch from two exporters of one server adds up, and a last use never moves back.
func TestExporter_Export_ReplicasAddUp(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, now)
	recent := now().Add(-30 * time.Second)

	for _, count := range []int64{10, 32} {
		exp := &redisexporter.Exporter{Dial: dialTo(fake), KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}

		require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", count, recent)}))
		require.NoError(t, exp.Close())

		recent = recent.Add(-time.Second)
	}

	counts, _ := fake.Hash("p:v1:{s}:h:" + now().Add(-30*time.Second).Format("2006-01-02T15"))
	assert.Equal(t, map[string]int64{"f": 42}, counts)
	assert.Equal(t, map[string]int64{"f": now().Add(-30 * time.Second).Unix()},
		fake.Snapshot()["p:v1:{s}:last"].ZSet)
}

func TestExporter_Export_Rejected(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		prefix   string
		wantText string
		events   []exporter.ExportableEvent
	}{
		{
			name:     "a feature event",
			wantText: "redisexporter: only usage records are exported: *exporter.FeatureEvent",
			events:   []exporter.ExportableEvent{new(exporter.FeatureEvent)},
			wantErr:  usagefold.ErrUnsupportedEvent,
		},
		{
			name:     "an unreadable lastUsed",
			wantText: `redisexporter: unreadable usage record: lastUsed "yesterday"`,
			events: []exporter.ExportableEvent{
				&exporter.UsageEvent{Kind: "usage", FlagSet: "s", Key: "f", Count: 1, LastUsed: "yesterday"},
			},
			wantErr: usagefold.ErrBadRecord,
		},
		{
			name:     "a prefix with a brace",
			prefix:   "a{b",
			wantText: "redisexporter: usage: key prefix must not hold a brace",
			events:   []exporter.ExportableEvent{usage("s", "f", 1, now())},
			wantErr:  nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			exp := &redisexporter.Exporter{
				KeyPrefix:       tt.prefix,
				HourlyRetention: time.Hour,
				Dial: func() (redis.UniversalClient, error) {
					dials.Add(1)

					return nil, errDial
				},
			}

			err := exp.Export(t.Context(), tt.events)
			require.EqualError(t, err, tt.wantText)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}

			assert.Zero(t, dials.Load(), "a rejected batch is not sent: the store is not dialled")
		})
	}
}

func TestExporter_Export_NothingToWrite(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	exp := &redisexporter.Exporter{HourlyRetention: time.Hour, Dial: func() (redis.UniversalClient, error) {
		dials.Add(1)

		return nil, errDial
	}}

	require.NoError(t, exp.Export(t.Context(), nil))
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 0, now())}))
	assert.Zero(t, dials.Load())
}

func TestExporter_Export_DialFails(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, now)

	var fail atomic.Bool

	fail.Store(true)

	exp := &redisexporter.Exporter{
		Dial: func() (redis.UniversalClient, error) {
			if fail.Load() {
				return nil, errDial
			}

			return dialTo(fake)()
		},
		KeyPrefix: "p", HourlyRetention: time.Hour, Now: now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	batch := []exporter.ExportableEvent{usage("s", "f", 1, now().Add(-time.Minute))}

	require.ErrorIs(t, exp.Export(t.Context(), batch), errDial)
	assert.Empty(t, fake.Commands())

	// the store comes back: the next flush dials again
	fail.Store(false)
	require.NoError(t, exp.Export(t.Context(), batch))
	assert.NotEmpty(t, fake.Commands())
}

func TestExporter_Export_StoreFaults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		name         string
		fault        valkeyfake.Fault
		skip         int
		wantCommands int
		cancelled    bool
	}{
		{name: "an error answer of one command fails the batch", fault: valkeyfake.FaultError, skip: 2,
			wantCommands: 7},
		{name: "a connection that closes fails the batch", fault: valkeyfake.FaultClose, skip: 1,
			wantErr: redisexporter.ErrUnavailable},
		{name: "a context that ended fails the batch", cancelled: true, wantErr: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, now)
			fake.Inject(tt.fault, tt.skip)

			exp := &redisexporter.Exporter{
				Dial: dialTo(fake), KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: time.Hour,
				LastUsedRetention: time.Hour, Now: now,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			err := exp.Export(ctx, []exporter.ExportableEvent{usage("s", "f", 1, now().Add(-time.Minute))})
			require.ErrorIs(t, err, redisexporter.ErrBatch)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}

			if tt.wantCommands > 0 {
				assert.Len(t, fake.Commands(), tt.wantCommands, "no command is retried by the exporter")
			}
		})
	}
}

// countingClient counts the calls of Close of the client it wraps.
type countingClient struct {
	redis.UniversalClient

	closes *atomic.Int32
}

func (c countingClient) Close() error {
	c.closes.Add(1)

	err := c.UniversalClient.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

func TestExporter_Close(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, now)

	var closes atomic.Int32

	dial := func() (redis.UniversalClient, error) {
		client, err := dialTo(fake)()
		if err != nil {
			return nil, err
		}

		return countingClient{UniversalClient: client, closes: &closes}, nil
	}

	exp := &redisexporter.Exporter{Dial: dial, KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}

	require.NoError(t, exp.Close(), "Close before the first export closes nothing")
	require.ErrorIs(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 1, now())}),
		redisexporter.ErrClosed)

	exp = &redisexporter.Exporter{Dial: dial, KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 1, now().Add(-time.Minute))}))
	require.NoError(t, exp.Close())
	require.NoError(t, exp.Close(), "Close is safe to call twice")
	assert.Equal(t, int32(1), closes.Load(), "the client that the exporter made is closed once")
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	assert.True(t, (&redisexporter.Exporter{}).IsBulk())
}

// A reply of the server reaches the error as its code word only: the text of a reply can hold a key name (the flag set
// and the prefix) or an address.
func TestExporter_Export_ReplyIsReducedToItsCode(t *testing.T) {
	t.Parallel()

	const prefix = "secretprefix"

	tests := []struct {
		name  string
		reply string
		code  string
		leaks []string
	}{
		{
			name:  "an ACL refusal that names the key",
			reply: "NOPERM User u has no permissions to access the '" + prefix + ":v1:{flagset-x}:h:2099' key",
			code:  "NOPERM",
			leaks: []string{prefix, "flagset-x", "User u"},
		},
		{
			name:  "a redirection that holds an address",
			reply: "MOVED 3999 10.9.8.7:6381",
			code:  "MOVED",
			leaks: []string{"10.9.8.7", "6381", "3999"},
		},
		{
			name:  "a wrong type of key",
			reply: "WRONGTYPE Operation against " + prefix + " key holding the wrong kind of value",
			code:  "WRONGTYPE",
			leaks: []string{prefix},
		},
		{
			name:  "a code that is not a word of codes",
			reply: "tenant:" + prefix + " too many",
			code:  "ERR",
			leaks: []string{"tenant", prefix},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, now)

			fake.InjectReply(tt.reply, 1)

			exp := &redisexporter.Exporter{
				Dial: dialTo(fake), KeyPrefix: prefix, HourlyRetention: time.Hour, DailyRetention: time.Hour,
				LastUsedRetention: time.Hour, Now: now,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			record := usage("flagset-x", "f", 1, now().Add(-time.Minute))
			err := exp.Export(t.Context(), []exporter.ExportableEvent{record})
			require.ErrorIs(t, err, redisexporter.ErrBatch)
			assert.Contains(t, err.Error(), "redisexporter: store replied "+tt.code)

			for _, leak := range append(tt.leaks, fake.Addr()) {
				assert.NotContains(t, err.Error(), leak)
			}
		})
	}
}

// hashTag is the part of a key up to the closing brace of its hash tag, empty for a key without one.
func hashTag(key string) string {
	end := strings.Index(key, "}")
	if end < 0 {
		return ""
	}

	return key[:end+1]
}

// withoutMarkerKeys removes the delivery markers of the Valkey exporter, one for each flag set, and fails when their
// hash tags are not exactly those of the flag sets (a marker of another tag would break a transaction on a cluster, and
// "b b" and "bb" must not meet).
func withoutMarkerKeys(
	t *testing.T, snap map[string]valkeyfake.Entry, prefix string, flagSets []string,
) map[string]valkeyfake.Entry {
	t.Helper()

	keys, err := layout.New(prefix)
	require.NoError(t, err)

	want := map[string]struct{}{}
	for _, name := range flagSets {
		want[hashTag(keys.MarkerKey(name, "i"))] = struct{}{}
	}

	out := make(map[string]valkeyfake.Entry, len(snap))
	got := map[string]struct{}{}

	for key, entry := range snap {
		if strings.Contains(key, "}:m:") {
			assert.NotContains(t, got, hashTag(key), "one marker for each flag set")
			got[hashTag(key)] = struct{}{}

			continue
		}

		out[key] = entry
	}

	assert.Equal(t, want, got, "each marker is in the hash tag of its own flag set")

	return out
}

// withoutMarkerCommands removes the SET of the marker of each transaction, and fails when their number is not that of
// the flag sets.
func withoutMarkerCommands(t *testing.T, cmds []string, want int) []string {
	t.Helper()

	out := make([]string, 0, len(cmds))

	for _, cmd := range cmds {
		if !strings.HasPrefix(cmd, "SET ") {
			out = append(out, cmd)
		}
	}

	assert.Len(t, cmds, len(out)+want, "one SET for each flag set")

	return out
}
