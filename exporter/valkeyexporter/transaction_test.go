package valkeyexporter_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// hourOnly is an exporter that writes one hourly bucket and a last use that never expires: five commands for each
// flag set with one flag (HINCRBY, EXPIREAT, ZADD, PERSIST, SET of the marker).
func hourOnly(env env) *valkeyexporter.Exporter {
	return &valkeyexporter.Exporter{Dial: env.dial, KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}
}

func hourOf(t time.Time) string { return t.Truncate(time.Hour).Format("2006-01-02T15") }

// TestExporter_Export_PartialFailureCountsOnce: a command that the server refuses when the transaction runs does not
// make the flush send the whole batch again, so the counts of the commands that ran are not added twice.
func TestExporter_Export_PartialFailureCountsOnce(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s", "a", 5, used), usage("s", "b", 7, used)}

	// the second command of the transaction, the HINCRBY of b, is refused as the transaction runs
	fake.InjectReply("WRONGTYPE Operation against a key holding the wrong kind of value", 1)

	require.NoError(t, exp.Export(t.Context(), events), "the flag set is committed: nothing is sent again")

	hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
	assert.Equal(t, int64(5), hash["a"], "the count that ran stays as it is")
	assert.NotContains(t, hash, "b")
	assert.Equal(t, int64(7), exp.Dropped(), "the count that was refused is reported lost")
}

// TestExporter_Export_OnlyTheSetsThatDidNotCommitAreRepeated: one flag set of the flush is refused before it
// ran; it is sent again alone, and the set that was committed is not.
func TestExporter_Export_OnlyTheSetsThatDidNotCommitAreRepeated(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s1", "a", 5, used), usage("s2", "b", 7, used)}

	// the first five commands are the ones of s1; the server refuses the first command of s2 as it is loading
	fake.InjectQueueReply("LOADING the dataset is loading", 5)

	require.NoError(t, exp.Export(t.Context(), events))

	first, _ := fake.Hash(hourKey("p", "s1", hourOf(used)))
	second, _ := fake.Hash(hourKey("p", "s2", hourOf(used)))

	assert.Equal(t, int64(5), first["a"], "the committed set is counted once")
	assert.Equal(t, int64(7), second["b"], "the set that did not commit is counted once")
	assert.Zero(t, exp.Dropped())
}

// TestExporter_Export_RefusalForGoodDropsOnlyThatSet: a set that the server refuses for good (no permission) is
// dropped and reported, with a log line on the change of state; the other sets and the later flushes are not hit.
func TestExporter_Export_RefusalForGoodDropsOnlyThatSet(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s1", "a", 5, used), usage("s2", "b", 7, used)}

	fake.InjectQueueReply("NOPERM no permissions", 0)

	require.NoError(t, exp.Export(ctx, events))
	require.NoError(t, exp.Export(ctx, events))

	first, _ := fake.Hash(hourKey("p", "s1", hourOf(used)))
	second, _ := fake.Hash(hourKey("p", "s2", hourOf(used)))

	assert.Equal(t, int64(5), first["a"], "dropped once, then written by the next flush")
	assert.Equal(t, int64(14), second["b"], "the set that was not refused is written by both flushes")
	assert.Equal(t, int64(5), exp.Dropped())
	assert.Equal(t, 1, logs.FilterMessageSnippet("refuses for good").Len(), "logged when it starts")
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops no counts again").Len(), "logged when it ends")
}

// TestExporter_Export_FlushIsBoundedByTimeout: a server that stops answering ends the flush used Timeout, not never.
func TestExporter_Export_FlushIsBoundedByTimeout(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	exp := hourOnly(store)
	exp.Timeout = 100 * time.Millisecond

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	fake.Inject(valkeyfake.FaultHang, 0)

	guard, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	err := exp.Export(guard, []exporter.ExportableEvent{usage("s", "a", 1, now().Add(-time.Minute))})
	require.ErrorIs(t, err, valkeyexporter.ErrBatch)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, guard.Err(), "the flush ended used its own bound, not used the bound of the test")
}

// TestExporter_Export_RefusalAtTheDoorIsNotLoss: a login that fails (a password that rotated), a refused MULTI or any
// code the exporter does not know fails the flush and counts nothing as lost; the next flush, after the cause is
// gone, delivers the counts once.
func TestExporter_Export_RefusalAtTheDoorIsNotLoss(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		reply string
		want  string
	}{
		{name: "wrong password", reply: "WRONGPASS invalid username-password pair.", want: "WRONGPASS"},
		{name: "no login", reply: "NOAUTH Authentication required.", want: "NOAUTH"},
		{name: "too many clients", reply: "ERR max number of clients reached", want: "ERR"},
		{name: "ACL without MULTI", reply: "NOPERM no permissions to run the 'multi' command", want: "NOPERM"},
		{name: "store full", reply: "OOM command not allowed when used memory > 'maxmemory'", want: "OOM"},
		{name: "a code nobody knows", reply: "FOOBAR something new", want: "FOOBAR"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			exp := hourOnly(store)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)
			events := []exporter.ExportableEvent{usage("s", "a", 5, used)}

			fake.RejectAll(tt.reply)

			err := exp.Export(t.Context(), events)
			require.ErrorIs(t, err, valkeyexporter.ErrBatch)
			assert.Contains(t, err.Error(), "store replied "+tt.want)
			assert.Zero(t, exp.Dropped(), "nothing is lost for good")

			hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
			assert.Empty(t, hash)

			fake.RejectAll("")

			require.NoError(t, exp.Export(t.Context(), events), "the batch that stayed is delivered")

			hash, _ = fake.Hash(hourKey("p", "s", hourOf(used)))
			assert.Equal(t, int64(5), hash["a"])
			assert.Zero(t, exp.Dropped())
		})
	}
}

// TestExporter_Export_QueueRefusals is the verdict of every code that a queued command can be refused with.
func TestExporter_Export_QueueRefusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		code         string
		wantDropped  int64
		wantErr      bool
		wantReadOnly bool
	}{
		{code: "NOPERM x", wantDropped: 5},
		{code: "WRONGTYPE x", wantDropped: 5},
		{code: "ERR x", wantDropped: 5},
		{code: "READONLY x", wantErr: true, wantReadOnly: true},
		{code: "MASTERDOWN x", wantErr: true},
		{code: "LOADING x", wantErr: true},
		{code: "BUSY x", wantErr: true},
		{code: "TRYAGAIN x", wantErr: true},
		{code: "CLUSTERDOWN x", wantErr: true},
		{code: "MOVED 1 h:1", wantErr: true},
		{code: "ASK 1 h:1", wantErr: true},
		{code: "OOM x", wantErr: true},
		{code: "NOREPLICAS x", wantErr: true},
		{code: "NOAUTH x", wantErr: true},
		{code: "WRONGPASS x", wantErr: true},
		{code: "FOOBAR x", wantErr: true},
		{code: "upstream timeout", wantErr: true},
		{code: "-", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			exp := hourOnly(store)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			// a refusal for good is sent once; one that may pass is sent again in the second round of the flush
			fake.InjectQueueReply(tt.code, 0)

			if tt.wantErr && !tt.wantReadOnly {
				fake.InjectQueueReply(tt.code, 0)
			}

			err := exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, now().Add(-time.Minute))})

			if tt.wantErr {
				require.ErrorIs(t, err, valkeyexporter.ErrBatch)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantDropped, exp.Dropped())
			assert.Equal(t, tt.wantReadOnly, exp.ReadOnly(), "READONLY, and only it, is the read-only state")
		})
	}
}

// TestExporter_Export_ReplyWithoutCodeIsOwed: a queue-time reply that begins with no code word (the text of a proxy in
// front of the server) is a passing condition, not a refusal for good: the flush fails, nothing is counted as lost,
// and the records are sent again and counted once when the server is back. A reply that really begins with ERR is
// dropped once.
func TestExporter_Export_ReplyWithoutCodeIsOwed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		reply       string
		wantErr     bool
		wantDropped int64
		wantCounted int64
	}{
		{name: "a proxy's text", reply: "upstream timeout", wantErr: true, wantCounted: 5},
		{name: "a real ERR reply", reply: "ERR unknown command", wantDropped: 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			exp := hourOnly(store)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)
			events := []exporter.ExportableEvent{usage("s", "a", 5, used)}

			// a refusal for good is sent once; one that may pass is sent again in the second round of the flush
			fake.InjectQueueReply(tt.reply, 0)

			if tt.wantErr {
				fake.InjectQueueReply(tt.reply, 0)
			}

			err := exp.Export(t.Context(), events)
			if tt.wantErr {
				require.ErrorIs(t, err, valkeyexporter.ErrBatch)
				assert.Contains(t, err.Error(), "store replied UNKNOWN")
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantDropped, exp.Dropped())

			if tt.wantErr {
				require.NoError(t, exp.Export(t.Context(), events), "the server is back: the batch that stayed goes")
			}

			hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
			assert.Equal(t, tt.wantCounted, hash["a"], "counted once, or never for a refusal for good")
			assert.Equal(t, tt.wantDropped, exp.Dropped())
		})
	}
}

// TestExporter_Export_MultiRefusedOnly: an ACL that refuses MULTI and allows the commands runs them outside a
// transaction. The set counts once, the flush fails so that the refusal is seen, and the resend does not add it again.
func TestExporter_Export_MultiRefusedOnly(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s", "a", 5, used)}

	fake.InjectMultiReply("NOPERM this user has no permissions to run the 'multi' command", 1)

	err := exp.Export(t.Context(), events)
	require.ErrorIs(t, err, valkeyexporter.ErrBatch)
	assert.Contains(t, err.Error(), "store replied NOPERM")

	require.NoError(t, exp.Export(t.Context(), events), "the resend finds everything written")

	hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
	assert.Equal(t, int64(5), hash["a"], "counted once")
	assert.Zero(t, exp.Dropped())
}

// TestExporter_Export_ResendCountsOnce: a flush that fails after one set committed is sent again whole by the event
// store; the set that was written is not counted again, and a new batch of equal content is.
func TestExporter_Export_ResendCountsOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// again builds the second batch from the first one.
		again func(first []exporter.ExportableEvent, used time.Time) []exporter.ExportableEvent
		name  string
		want1 int64
		want2 int64
	}{
		{
			name:  "the same records are sent again",
			again: func(first []exporter.ExportableEvent, _ time.Time) []exporter.ExportableEvent { return first },
			want1: 5, want2: 7,
		},
		{
			name: "the same records and a new one",
			again: func(first []exporter.ExportableEvent, used time.Time) []exporter.ExportableEvent {
				return append(append([]exporter.ExportableEvent{}, first...), usage("s1", "c", 2, used))
			},
			want1: 5, want2: 7,
		},
		{
			name: "a new batch of equal content",
			again: func(_ []exporter.ExportableEvent, used time.Time) []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s1", "a", 5, used), usage("s2", "b", 7, used)}
			},
			want1: 10, want2: 7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			exp := hourOnly(store)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)
			first := []exporter.ExportableEvent{usage("s1", "a", 5, used), usage("s2", "b", 7, used)}

			// s1 commits (five commands); s2 is refused in both rounds of the flush
			fake.InjectQueueReply("LOADING x", 5)
			fake.InjectQueueReply("LOADING x", 0)

			require.ErrorIs(t, exp.Export(t.Context(), first), valkeyexporter.ErrBatch)
			require.NoError(t, exp.Export(t.Context(), tt.again(first, used)))

			one, _ := fake.Hash(hourKey("p", "s1", hourOf(used)))
			two, _ := fake.Hash(hourKey("p", "s2", hourOf(used)))

			assert.Equal(t, tt.want1, one["a"])
			assert.Equal(t, tt.want2, two["b"])
		})
	}
}

// TestExporter_Export_MultiRefusedThenACommandFails: an ACL that refuses MULTI only runs the commands outside a
// transaction. A command that fails there, with any code, loses its count: the others applied, so the set is not sent
// again (that would count them twice). The loss is counted and logged, not silent.
func TestExporter_Export_MultiRefusedThenACommandFails(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s", "a", 5, used), usage("s", "b", 7, used)}

	fake.InjectMultiReply("NOPERM this user has no permissions to run the 'multi' command", 1)
	fake.InjectReply("LOADING the dataset is loading", 0)

	err := exp.Export(ctx, events)
	require.ErrorIs(t, err, valkeyexporter.ErrBatch)

	require.NoError(t, exp.Export(ctx, events), "the resend finds everything written")

	hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
	assert.Equal(t, int64(7), hash["b"], "the command that ran counted once")
	assert.Empty(t, hash["a"], "the command that failed did not")
	assert.Equal(t, int64(5), exp.Dropped(), "its count is lost, and counted as lost")
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts").Len())
}
