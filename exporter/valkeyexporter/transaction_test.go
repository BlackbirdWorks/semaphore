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

// hourOnly is an exporter that writes one hourly bucket and a last use that never expires: four commands for each
// flag set with one flag (HINCRBY, EXPIREAT, ZADD, PERSIST).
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

	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s1", "a", 5, used), usage("s2", "b", 7, used)}

	// the first four commands are the ones of s1; the server refuses the first command of s2 as it is loading
	fake.InjectQueueReply("LOADING the dataset is loading", 4)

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

	t.Cleanup(func() { _ = exp.Close() })

	fake.Inject(valkeyfake.FaultHang, 0)

	guard, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	err := exp.Export(guard, []exporter.ExportableEvent{usage("s", "a", 1, now().Add(-time.Minute))})
	require.ErrorIs(t, err, valkeyexporter.ErrBatch)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, guard.Err(), "the flush ended used its own bound, not used the bound of the test")
}
