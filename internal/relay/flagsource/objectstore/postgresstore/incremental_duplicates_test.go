package postgresstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// tableWide is the key of the whole table: it spans the rows of every flag set, so a flag name can have several rows.
func (r *rig) tableWide(flagset, config string, updated int64) {
	r.srv.Upsert("", table, pgfake.JSON(flagA, config).InFlagset(flagset).At(updated))
}

func (r *rig) getAll(t *testing.T) (objectstore.Object, error) {
	t.Helper()

	got, err := read(t.Context(), r.store, keyFlags, r.etag)
	if err == nil {
		r.etag = got.ETag
	}

	return got, err
}

func TestStore_Get_DuplicateNameLosingRowChangesInTheWindow(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.tableWide("x", `{"v":"1"}`, baseMs)
	env.tableWide("y", `{"v":"2"}`, baseMs)
	env.srv.Upsert("", table, pgfake.JSON("b", `{}`).InFlagset("x").At(baseMs+10*minute))
	env.srv.SetClock(baseMs + 10*minute)

	got, err := env.getAll(t)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"},"b":{}}`, string(got.Bytes), "the definition that sorts last")

	// only the losing row changes; the winning row is outside the window of the next delta
	env.srv.SetClock(baseMs + 11*minute)
	env.tableWide("x", `{"v":"0"}`, baseMs+11*minute)

	_, err = env.getAll(t)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the winner is still the definition that sorts last")

	got, err = read(t.Context(), env.store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"},"b":{}}`, string(got.Bytes))
}

func TestStore_Get_DuplicateNameWinningRowDeleted(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.tableWide("x", `{"v":"1"}`, baseMs)
	env.tableWide("y", `{"v":"2"}`, baseMs)

	_, err := env.getAll(t)
	require.NoError(t, err)

	logs := env.logs.String()
	assert.Contains(t, logs, "several rows")

	env.srv.SetClock(baseMs + 10*minute)
	env.srv.Remove("", table, flagA, "y")

	got, err := env.getAll(t)
	require.NoError(t, err, "the surviving row is the flag now")
	assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.Bytes))

	stats := env.store.Stats()[0].Stats
	assert.Zero(t, stats.DeltaPasses, "while a name had two rows no delta was read")
	assert.Equal(t, 2, stats.FullPasses)
	assert.Equal(t, 1, countLines(env.logs, "WARN", "has several rows"), "once, naming no content")
	assert.True(t, hasLine(env.logs, "INFO", "has one row again"))

	// one row for each name again: the deltas come back
	_, err = env.getAll(t)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 1, env.store.Stats()[0].Stats.DeltaPasses)
	assert.False(t, env.store.Stats()[0].Stats.DeltaUnavailable)
}

func TestStore_Get_DuplicateNamesAreReadInFullAtEveryPass(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.tableWide("x", `{"v":"1"}`, baseMs)
	env.tableWide("y", `{"v":"2"}`, baseMs)

	for range 3 {
		_, err := env.getAll(t)
		if err != nil {
			require.ErrorIs(t, err, objectstore.ErrNotModified)
		}
	}

	stats := env.store.Stats()[0].Stats
	assert.Equal(t, 3, stats.FullPasses)
	assert.Zero(t, stats.DeltaPasses)
	assert.True(t, stats.DeltaUnavailable, "visible in the stats")
	assert.Equal(t, 1, countLines(env.logs, "WARN", "has several rows"), "once, not at each pass")
	assert.NotContains(t, env.logs.String(), `"v"`, "no content in the log")
}

func TestStore_Get_ModifiedIsOfTheCurrentRows(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)
	env.put("b", `{"v":"1"}`, baseMs+10*minute)
	env.srv.SetClock(baseMs + 10*minute)

	first, err := env.get(t.Context())
	require.NoError(t, err)
	assert.Equal(t, baseMs+10*minute, first.Modified.UnixMilli(), "the newest row")

	// a hard delete of the newest row: the warm reader and a new reader report the time of the same flags
	env.srv.Remove("", table, "b", "one")

	// the newest row is gone: a read that lacks it may be a replica that is behind, so it is taken after the grace
	_, _ = env.get(t.Context())
	env.env.advance(deltaset.DefaultStaleGrace)

	warm, err := env.get(t.Context())
	require.NoError(t, err)

	fresh, err := read(t.Context(), storeOn(t, env.srv.URI(reader, readerPW), nil), fileKey, "")
	require.NoError(t, err)
	assert.Equal(t, string(fresh.Bytes), string(warm.Bytes))
	assert.Equal(t, fresh.Modified, warm.Modified, "readers agree")
	assert.Equal(t, baseMs, warm.Modified.UnixMilli(), "not the time of a row that is gone")
}
