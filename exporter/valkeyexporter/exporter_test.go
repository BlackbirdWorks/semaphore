package valkeyexporter_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

var errDial = errors.New("dial refused")

func fakeEnv(t *testing.T) (env, *valkeyfake.Store) {
	t.Helper()

	store, fake := fakeEnvAt(t, now)

	// a fault that a test injects is used by the end of it: one that never fired would let the test pass without the
	// failure it means to cause
	t.Cleanup(func() { assert.Zero(t, fake.Pending(), "an injected fault was never used") })

	return store, fake
}

// fakeEnvAt is fakeEnv with the clock of the server (the expiry of its keys).
func fakeEnvAt(t *testing.T, serverNow func() time.Time) (env, *valkeyfake.Store) {
	t.Helper()

	fake := valkeyfake.Start(t, serverNow)

	return env{
		dial: func() (valkey.Client, error) {
			return valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			})
		},
		snapshot: func(t *testing.T, prefix string) map[string]entry {
			t.Helper()

			snap := fake.Snapshot()
			for key := range snap {
				if key == prefix+":v1:retention" || strings.Contains(key, "}:m:") {
					// the retentions note and the idempotency markers are checked by their own tests
					delete(snap, key)

					continue
				}

				assert.True(t, strings.HasPrefix(key, prefix+":v1:{"), key)

				tag := key[len(prefix)+2 : strings.Index(key[len(prefix)+2:], "}")+len(prefix)+2]
				assert.NotEmpty(t, tag, key)
			}

			return snap
		},
	}, fake
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	runScenarios(t, func(t *testing.T) env {
		t.Helper()

		store, _ := fakeEnv(t)

		return store
	}, false)
}

func TestExporter_Export_Commands(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	exp := &valkeyexporter.Exporter{
		Dial: store.dial, KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour,
		LastUsedRetention: 2 * time.Hour,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	instant := clocktest.Instant()
	last := instant.Add(-30 * time.Second)
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 5, last)}))

	wantExpireHour := last.Truncate(time.Hour).Add(time.Hour + time.Hour).Unix()
	wantExpireDay := last.Truncate(24 * time.Hour).Add(24*time.Hour + 2*time.Hour).Unix()
	wantExpireLast := instant.Add(2 * time.Hour).Unix()
	wantCutoff := instant.Add(-2 * time.Hour).Unix()
	hourBucket := last.Format(hourText)
	dayBucket := last.Format(dayText)

	assert.Equal(t, []string{
		"HINCRBY p:v1:{s}:d:" + dayBucket + " f 5",
		"EXPIREAT p:v1:{s}:d:" + dayBucket + " " + itoa(wantExpireDay),
		"HINCRBY p:v1:{s}:h:" + hourBucket + " f 5",
		"EXPIREAT p:v1:{s}:h:" + hourBucket + " " + itoa(wantExpireHour),
		"ZADD p:v1:{s}:last GT " + itoa(last.Unix()) + " f",
		"ZREMRANGEBYSCORE p:v1:{s}:last -inf (" + itoa(wantCutoff),
		"EXPIREAT p:v1:{s}:last " + itoa(wantExpireLast),
	}, withoutMarker(t, fake.Commands(), "p:v1:{s}:m:", "EX", "7200"))
}

// TestExporter_Export_TenThousandFlagsCommands: a flush of 10,000 flags of one set costs a probe and ONE transaction
// (RoundTrips), and the server sees one HINCRBY for each flag in each kept bucket and ONE ZADD for the last-use set
// (one command for the flush: 10,000 flags are far below what Valkey takes in one command). A write of one command
// for each flag, or of one ZADD for each flag, fails here; so does a wrong count, bucket, expiry or score: the
// hourly and the daily hash, the last-use set and the marker are compared whole with what the test builds from its
// own events.
func TestExporter_Export_TenThousandFlagsCommands(t *testing.T) {
	t.Parallel()

	const flags = 10_000

	store, fake := fakeEnv(t)
	exp := &valkeyexporter.Exporter{
		Dial: store.dial, Now: now, KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: time.Hour,
		LastUsedRetention: time.Hour,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	used := now().Add(-time.Minute)
	events := make([]exporter.ExportableEvent, 0, flags)

	for i := range flags {
		events = append(events, usage("s", "flag-"+strconv.Itoa(i), countOf(i), used))
	}

	require.NoError(t, exp.Export(t.Context(), events))

	verbs := map[string]int{}

	for _, command := range fake.Commands() {
		verbs[strings.Fields(command)[0]]++
	}

	const chunks = flags / kvusage.FlagsPerTransaction

	wantVerbs := map[string]int{
		"HINCRBY": 2 * flags, "EXPIREAT": 3 * chunks, "ZADD": chunks, "ZREMRANGEBYSCORE": chunks, "SET": chunks,
	}

	assert.Equal(t, wantVerbs, verbs)
	assert.Equal(
		t,
		int64(5),
		exp.RoundTrips(),
		"the role, the probe and three trips of up to eight transactions of 500 flags",
	)
	assert.Equal(t, 0, exp.Remembered(), "a flush that succeeded remembers nothing")
	assert.Zero(t, exp.Dropped())

	wantCounts := make(map[string]int64, flags)
	wantLast := make(map[string]int64, flags)

	for i := range flags {
		wantCounts["flag-"+strconv.Itoa(i)] = countOf(i)
		wantLast["flag-"+strconv.Itoa(i)] = used.Unix()
	}

	hourKey := "p:v1:{s}:h:" + used.Format(hourText)
	dayKey := "p:v1:{s}:d:" + used.Format(dayText)
	lastKey := "p:v1:{s}:last"

	snap := fake.Snapshot()
	delete(snap, "p:v1:retention") // the retentions note has its own test

	var markerKeys []string

	for key := range snap {
		if strings.HasPrefix(key, "p:v1:{s}:m:") {
			markerKeys = append(markerKeys, key)
		}
	}

	require.Len(t, markerKeys, chunks, "a marker for each transaction")

	want := map[string]entry{
		hourKey: {Hash: wantCounts, ExpireAt: used.Truncate(time.Hour).Add(2 * time.Hour).Unix()},
		dayKey:  {Hash: wantCounts, ExpireAt: used.Truncate(24 * time.Hour).Add(25 * time.Hour).Unix()},
		lastKey: {ZSet: wantLast, ExpireAt: now().Add(time.Hour).Unix()},
	}

	// the marker of chunk 0 is named by the instance, that of chunk k by the instance and k; its value is the instance
	// and the number of the transaction (the chunks of the one flag set are numbered in order)
	instance := strings.TrimPrefix(slices.Min(markerKeys), "p:v1:{s}:m:")

	for idx := range chunks {
		key := "p:v1:{s}:m:" + instance
		if idx > 0 {
			key += "-" + strconv.Itoa(idx)
		}

		want[key] = entry{Text: instance + "-" + strconv.Itoa(idx+1), ExpireAt: now().Add(2 * time.Hour).Unix()}
	}

	assert.Equal(t, want, snap)
}

// countOf is the count of the flag number i of the ten-thousand-flag test: it varies, so that a count written to the
// wrong flag or summed over the flags is seen.
func countOf(i int) int64 { return int64(i%7 + 1) }

// TestExporter_Export_RollingRetention: replicas of two settings write to one store during a rolling change. A
// replica that never prunes removes the expiry of the last-use key with every flush, so an expiry that a replica of
// the old setting put back goes at the next flush of the new one and does not outlive the old replicas.
func TestExporter_Export_RollingRetention(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	keep := &valkeyexporter.Exporter{Dial: store.dial, Now: now, KeyPrefix: "p", DailyRetention: 2 * time.Hour}
	prune := &valkeyexporter.Exporter{
		Dial: store.dial, Now: now, KeyPrefix: "p", DailyRetention: 2 * time.Hour, LastUsedRetention: 24 * time.Hour,
	}

	t.Cleanup(func() {
		assert.NoError(t, keep.Close())
		assert.NoError(t, prune.Close())
	})

	recent := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s", "f", 1, recent)}
	last := lastKey("p", "s")

	require.NoError(t, keep.Export(t.Context(), events))
	assert.Zero(t, fake.Snapshot()[last].ExpireAt, "never pruning leaves no expiry")

	require.NoError(t, prune.Export(t.Context(), events))
	assert.NotZero(t, fake.Snapshot()[last].ExpireAt, "a replica of the old setting sets its expiry")

	require.NoError(t, keep.Export(t.Context(), events))
	assert.Zero(t, fake.Snapshot()[last].ExpireAt, "the next flush of the new setting removes it again")
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func TestExporter_Export_Rejected(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		wantText string
		events   []exporter.ExportableEvent
	}{
		{
			name:     "a feature event",
			wantText: "write usage records: valkeyexporter: only usage records are exported: *exporter.FeatureEvent",
			events:   []exporter.ExportableEvent{new(exporter.FeatureEvent)},
			wantErr:  usagefold.ErrUnsupportedEvent,
		},
		{
			name:     "an unreadable lastUsed",
			wantText: `write usage records: valkeyexporter: unreadable usage record: lastUsed "yesterday"`,
			events: []exporter.ExportableEvent{
				&exporter.UsageEvent{Kind: "usage", FlagSet: "s", Key: "f", Count: 1, LastUsed: "yesterday",
					WindowStart:  "",
					WindowEnd:    "",
					CreationDate: 0,
				},
			},
			wantErr: usagefold.ErrBadRecord,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			exp := &valkeyexporter.Exporter{Dial: func() (valkey.Client, error) {
				dials.Add(1)

				return nil, errDial
			}}

			err := exp.Export(t.Context(), tt.events)
			require.ErrorIs(t, err, tt.wantErr)
			require.EqualError(t, err, tt.wantText)
			assert.Zero(t, dials.Load(), "a rejected batch is not sent: the store is not dialled")
		})
	}
}

func TestExporter_Export_NothingToWrite(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32

	exp := &valkeyexporter.Exporter{Dial: func() (valkey.Client, error) {
		dials.Add(1)

		return nil, errDial
	}, HourlyRetention: time.Hour}

	require.NoError(t, exp.Export(t.Context(), nil))
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 0, now())}))
	assert.Zero(t, dials.Load())
}

func TestExporter_Export_DialFails(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)

	var fail atomic.Bool

	fail.Store(true)

	exp := &valkeyexporter.Exporter{
		Dial: func() (valkey.Client, error) {
			if fail.Load() {
				return nil, errDial
			}

			return store.dial()
		},
		KeyPrefix: "p", HourlyRetention: time.Hour,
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
		name     string
		wantErrs []error
		fault    valkeyfake.Fault
		skip     int
		deadline bool
	}{
		{
			name:     "a store that never answers fails at the deadline",
			fault:    valkeyfake.FaultHang,
			skip:     0,
			deadline: true,
			wantErrs: []error{valkeyexporter.ErrBatch, context.DeadlineExceeded},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			fake.Inject(tt.fault, tt.skip)

			exp := &valkeyexporter.Exporter{
				Dial:              store.dial,
				KeyPrefix:         "p",
				HourlyRetention:   time.Hour,
				DailyRetention:    time.Hour,
				LastUsedRetention: time.Hour,
				Now:               now,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			ctx := t.Context()

			if tt.deadline {
				var cancel context.CancelFunc

				ctx, cancel = context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
			}

			err := exp.Export(ctx, []exporter.ExportableEvent{usage("s", "f", 1, now().Add(-time.Minute))})
			require.Error(t, err)

			for _, want := range tt.wantErrs {
				require.ErrorIs(t, err, want)
			}
		})
	}
}

// countingClient counts the calls of Close of the client it wraps.
type countingClient struct {
	valkey.Client

	closes *atomic.Int32
}

func (c countingClient) Close() {
	c.closes.Add(1)
	c.Client.Close()
}

func TestExporter_Close(t *testing.T) {
	t.Parallel()

	store, _ := fakeEnv(t)

	var closes atomic.Int32

	exp := &valkeyexporter.Exporter{
		Dial: func() (valkey.Client, error) {
			client, err := store.dial()
			if err != nil {
				return nil, err
			}

			return countingClient{Client: client, closes: &closes}, nil
		},
		KeyPrefix: "p", HourlyRetention: time.Hour, Now: now,
	}

	require.NoError(t, exp.Close(), "Close before the first export closes nothing")
	assert.Zero(t, closes.Load())

	exp = &valkeyexporter.Exporter{Dial: exp.Dial, KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 1, now().Add(-time.Minute))}))
	require.NoError(t, exp.Close())
	require.NoError(t, exp.Close(), "Close is safe to call twice")
	assert.Equal(t, int32(1), closes.Load(), "the client that the exporter made is closed once")

	err := exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 1, now())})
	require.ErrorIs(t, err, valkeyexporter.ErrClosed)
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	assert.True(t, (&valkeyexporter.Exporter{}).IsBulk())
}

// A reply of the server reaches the error and the log as its code word only: the text of a reply can hold a key name
// (the flag set and the prefix) or an address.
func TestExporter_Export_ReplyIsReducedToItsCode(t *testing.T) {
	t.Parallel()

	const prefix = "secretprefix"

	tests := []struct {
		name  string
		reply string
		code  string
		leaks []string
		// retried is true for a refusal that may pass: it fails the flush, after the repeat.
		retried bool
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
			code:  "MOVED", retried: true,
			leaks: []string{"10.9.8.7", "6381", "3999"},
		},
		{
			name:  "a wrong type of key",
			reply: "WRONGTYPE Operation against " + prefix + " key holding the wrong kind of value",
			code:  "WRONGTYPE",
			leaks: []string{prefix},
		},
		{
			name:    "a code that is not a word of codes is owed, not lost",
			reply:   "tenant:" + prefix + " too many",
			code:    "UNKNOWN",
			retried: true,
			leaks:   []string{"tenant", prefix},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)

			fake.InjectQueueReply(tt.reply, 1)

			if tt.retried {
				fake.InjectQueueReply(tt.reply, 1)
			}

			exp := &valkeyexporter.Exporter{
				Dial: store.dial, KeyPrefix: prefix, HourlyRetention: time.Hour, DailyRetention: time.Hour,
				LastUsedRetention: time.Hour, Now: now,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			record := usage("flagset-x", "f", 1, now().Add(-time.Minute))
			err := exp.Export(ctx, []exporter.ExportableEvent{record})

			var text strings.Builder

			if tt.retried {
				require.ErrorIs(t, err, valkeyexporter.ErrBatch)
				assert.Contains(t, err.Error(), "valkeyexporter: store replied "+tt.code)

				text.WriteString(err.Error())
				assert.Zero(t, exp.Dropped(), "a refusal that may pass loses nothing")
			} else {
				require.NoError(t, err, "a refusal for good drops the counts and does not fail the flush")
				assert.Equal(t, int64(1), exp.Dropped(), "one use is lost once, though two counts miss it")
				assert.Equal(t, 1, logs.FilterMessageSnippet("refuses for good").Len())
			}

			// the logs of the retry path too: a repeated refusal must not leak what the reply holds
			for _, entry := range logs.All() {
				text.WriteString(entry.Message + fmt.Sprint(entry.ContextMap()))
			}

			if !tt.retried {
				assert.Contains(t, text.String(), tt.code)
			}

			for _, leak := range append(tt.leaks, fake.Addr()) {
				assert.NotContains(t, text.String(), leak)
			}
		})
	}
}

// A flush that fails without a reply of the server is the class unavailable: the error of the client holds the address.
func TestExporter_Export_NonReplyFailureIsUnavailable(t *testing.T) {
	t.Parallel()

	const prefix = "secretprefix"

	tests := []struct {
		want    error
		notWant error
		name    string
		cancel  bool
	}{
		{name: "a connection that closes mid flush", want: valkeyexporter.ErrUnavailable, notWant: context.Canceled},
		{
			name: "a context that is cancelled", cancel: true,
			want: context.Canceled, notWant: valkeyexporter.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			ctx := t.Context()

			if tt.cancel {
				var cancel context.CancelFunc

				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			exp := &valkeyexporter.Exporter{
				Dial: store.dial, KeyPrefix: prefix, HourlyRetention: time.Hour, DailyRetention: time.Hour,
				LastUsedRetention: time.Hour, Now: now,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			if !tt.cancel {
				// the server goes away after the first flush: the repeat of the flush fails too
				require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("warm", "f", 1, now())}))
				fake.Close()
			}

			err := exp.Export(ctx, []exporter.ExportableEvent{usage("flagset-x", "f", 1, now().Add(-time.Minute))})
			require.ErrorIs(t, err, valkeyexporter.ErrBatch)
			require.ErrorIs(t, err, tt.want)
			require.NotErrorIs(t, err, tt.notWant)

			host, port, found := strings.Cut(fake.Addr(), ":")
			require.True(t, found)

			for _, leak := range []string{host, port, fake.Addr(), prefix, "flagset-x", "dial", "tcp"} {
				assert.NotContains(t, err.Error(), leak)
			}
		})
	}
}

// withoutMarker checks that the last command of a transaction is the SET of its delivery marker (key under keyPrefix,
// the id of the transaction as the value, a relative expiry) and returns the commands before it.
func withoutMarker(t *testing.T, cmds []string, keyPrefix string, wantExpiry ...string) []string {
	t.Helper()

	require.NotEmpty(t, cmds)

	last := strings.Fields(cmds[len(cmds)-1])
	require.Len(t, last, 3+len(wantExpiry))
	assert.Equal(t, "SET", last[0])
	assert.True(t, strings.HasPrefix(last[1], keyPrefix), last[1])
	assert.Equal(
		t,
		strings.TrimPrefix(last[1], keyPrefix)+"-1",
		last[2],
		"the value is the id of the first transaction",
	)
	assert.Equal(t, wantExpiry, last[3:])

	return cmds[:len(cmds)-1]
}
