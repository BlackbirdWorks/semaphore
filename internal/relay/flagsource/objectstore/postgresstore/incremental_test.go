package postgresstore_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// The update times of the tests, in UTC milliseconds.
const (
	baseMs   = int64(1_700_000_000_000)
	minute   = int64(60_000)
	fileKey  = "flags/one.json"
	otherKey = "flags/other.json"
	fileName = "flags/one"
)

// rig is a fake server with a table that has the update column, and a store on it that logs and has an elapsed source
// of its own.
type rig struct {
	srv   *pgfake.Server
	env   *deltaEnv
	store *postgresstore.Store
	logs  *lockedBuffer
	etag  string
}

func newRig(t *testing.T, stamping pgfake.Stamping) *rig {
	t.Helper()

	env := newDeltaEnv(t)
	env.srv.SetStamping("", table, stamping)
	env.srv.SetClock(baseMs)

	logger, logs := capturedLogger()
	store := storeOn(t, env.srv.URI(reader, readerPW), func(cfg *postgresstore.Config) {
		cfg.Timing = deltaset.Config{Elapsed: env.now}
		cfg.Logger = logger
	})

	return &rig{srv: env.srv, env: env, store: store, logs: logs}
}

func (r *rig) put(name, config string, updated int64) {
	r.srv.Upsert("", table, pgfake.JSON(name, config).InFlagset("one").At(updated))
}

// get reads the file as the engine does and keeps the ETag.
func (r *rig) get(ctx context.Context) (objectstore.Object, error) {
	got, err := r.store.Get(ctx, objectstore.GetRequest{Key: fileKey, ETag: r.etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	r.etag = got.ETag

	return got, nil
}

func (r *rig) stats(t *testing.T) deltaset.Stats {
	t.Helper()

	all := r.store.Stats()
	require.Len(t, all, 1)
	require.Equal(t, fileName, all[0].Key)

	return all[0].Stats
}

func TestStore_Get_TableWithoutUpdateColumn(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampNone)
	env.put(flagA, `{"v":"1"}`, baseMs)

	for range 3 {
		got, err := env.store.Get(t.Context(), objectstore.GetRequest{Key: fileKey, Limit: limit})
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.Bytes))
		assert.True(t, got.Modified.IsZero(), "no update column, no modification time")
	}

	assert.Len(t, env.srv.Probes(), 1, "the catalog is asked once, not at every pass")
	assert.Len(t, env.srv.Statements(), 3, "one plain statement for each pass, none that fails")

	for _, statement := range env.srv.Statements() {
		assert.NotContains(t, statement, "updated_at", "the plain statement of before")
	}

	assert.Equal(t, 1, strings.Count(env.logs.String(), "\n"), "one line, for the state, not for each pass")
	assert.Contains(t, env.logs.String(), `"level":"INFO"`)
	assert.Contains(t, env.logs.String(), `"table":"flags"`)
	assert.Contains(t, env.logs.String(), "updated_at")

	stats := env.stats(t)
	assert.True(t, stats.DeltaUnavailable, "the stats say that every pass is a full read")
	assert.Equal(t, 3, stats.FullPasses)
	assert.Zero(t, stats.DeltaPasses)
}

func TestStore_Get_TableWithTheColumnButNoTrigger(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampColumn)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	assert.Contains(t, env.logs.String(), "trigger")
	assert.Contains(t, env.logs.String(), `"level":"INFO"`)
	assert.True(t, env.stats(t).DeltaUnavailable)
}

func TestStore_Get_ColumnAppearsLater(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampNone)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.srv.SetStamping("", table, pgfake.StampTrigger)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Len(t, env.srv.Probes(), 1, "not asked again before the backstop interval")

	env.env.advance(deltaset.DefaultBackstopEvery)

	env.put(flagA, `{"v":"2"}`, baseMs+minute)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes))
	assert.Len(t, env.srv.Probes(), 2)
	assert.Contains(t, env.logs.String(), "reads only the rows changed")

	env.put(flagA, `{"v":"3"}`, baseMs+2*minute)

	got, err = env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"3"}}`, string(got.Bytes))

	stats := env.stats(t)
	assert.False(t, stats.DeltaUnavailable)
	assert.Equal(t, 1, stats.DeltaPasses)
	assert.Equal(t, got.Modified, time.UnixMilli(baseMs+2*minute).UTC())
}

func TestStore_Get_ColumnDroppedLater(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.srv.SetStamping("", table, pgfake.StampNone)
	env.put(flagA, `{"v":"2"}`, baseMs+minute)

	got, err := env.get(t.Context())
	require.NoError(t, err, "the read goes on with the plain statement in the same pass")
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes))
	assert.True(t, env.stats(t).DeltaUnavailable)
	assert.Contains(t, env.logs.String(), "no timestamptz column")
	assert.NotContains(t, env.logs.String(), `"level":"ERROR"`)

	statements := len(env.srv.Statements())

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Len(t, env.srv.Statements(), statements+1, "one statement for the next pass, and it works")
}

func TestStore_Get_ConfiguredColumnMissingOnAStampedTable(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.srv.Define("", table, pgfake.DefaultColumns())
	env.srv.SetStamping("", table, pgfake.StampTrigger)

	logger, logs := capturedLogger()
	store := storeOn(t, env.srv.URI(reader, readerPW), func(cfg *postgresstore.Config) {
		cfg.Logger = logger
		cfg.Columns = postgresstore.Columns{Config: colBody}
	})

	_, err := read(t.Context(), store, keyFlags, "")
	require.ErrorIs(t, err, postgresstore.ErrColumn)
	assert.Contains(t, logs.String(), `"level":"ERROR"`)
	assert.Contains(t, logs.String(), msgColumn)
}

func TestStore_Get_DeltaStatement(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.put(flagA, `{"v":"2"}`, baseMs+10*minute)

	_, err = env.get(t.Context())
	require.NoError(t, err)

	statements, args := env.srv.Statements(), env.srv.Arguments()
	require.Len(t, statements, 2)

	assert.NotContains(t, statements[0], `"updated_at" >=`, "the first pass reads in full")
	assert.Contains(t, statements[1], `"updated_at" >= $3`)

	since := time.UnixMilli(baseMs - 2*minute).UTC()

	require.Len(t, args[1], 3)
	assert.Equal(t, limitArg, args[1][0])
	assert.Equal(t, "one", args[1][1], "the flag set is a bind parameter")
	assert.Contains(t, args[1][2], since.Format("2006-01-02 15:04:05"), "the mark less the overlap, in UTC")
	assert.NotContains(t, strings.Join(statements, " "), "one", "no value in the text of a statement")

	// the size guard is taken of the rows the pass reads, never of the whole table: the count of the statement
	// (the part before the join) does not look at the size of any config
	counting, changed, joined := strings.Cut(statements[1], ") s LEFT JOIN (")
	require.True(t, joined)
	assert.NotContains(t, counting, "octet_length", "the count does not measure every row")
	assert.Contains(t, changed, "octet_length")
	assert.Contains(t, changed, `"updated_at" >= $3`, "the size is taken in the delta of changed rows")
}

func TestStore_Get_DeleteAndInsertInOneInterval(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put("a", `{"v":"1"}`, baseMs)
	env.put("b", `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.srv.Remove("", table, "a", "one")
	env.put("c", `{"v":"1"}`, baseMs+10*minute)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"b":{"v":"1"},"c":{"v":"1"}}`, string(got.Bytes), "the count did not move but the keys did")
	assert.Equal(t, 1, env.stats(t).CountMismatches)
	assert.Equal(t, 2, env.stats(t).FullPasses)
}

func TestStore_Get_UnreadableConfigKeepsTheHeldFlag(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.put(flagA, `[1]`, baseMs+minute)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the held definition is served")
	assert.Contains(t, env.logs.String(), "no JSON object")
	assert.NotContains(t, env.logs.String(), `[1]`, "no row content in the log")

	env.put(flagA, `{"v":"2"}`, baseMs+2*minute)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes))
	assert.Contains(t, env.logs.String(), "every config can be read again")
}

func TestStore_Get_ContextEndsMidPass(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	first, err := env.get(t.Context())
	require.NoError(t, err)

	env.put(flagA, `{"v":"2"}`, baseMs+10*minute)

	ctx, cancel := context.WithCancel(t.Context())

	env.srv.Hold(func(held context.Context) error {
		cancel()
		<-held.Done()

		return nil
	})

	got, err := env.store.Get(ctx, objectstore.GetRequest{Key: fileKey, Limit: limit})
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, got.Bytes, "a pass that ends is a failed pass, never an empty file")

	env.srv.Hold(nil)

	again, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(again.Bytes))
	assert.NotEqual(t, first.ETag, again.ETag)
	assert.Zero(t, env.stats(t).CountMismatches)
}

func TestStore_Get_FailedDeltaKeepsLastGood(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.put(flagA, `{"v":"2"}`, baseMs+10*minute)
	env.srv.Inject(pgfake.FaultShutdown)

	_, err = env.get(t.Context())

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.True(t, fetch.Retryable)
	assert.NotContains(t, err.Error(), "127.0.0.1", "no host in the error")

	env.srv.Inject(pgfake.FaultNone)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes))
	assert.Equal(t, 1, env.stats(t).FullPasses)
	assert.Equal(t, 1, env.stats(t).DeltaPasses)
}

func TestStore_Get_FlagsetsOfOneTableAreIndependent(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)
	env.srv.Upsert("", table, pgfake.JSON(flagA, `{"v":"other"}`).InFlagset("other").At(baseMs))

	_, err := env.get(t.Context())
	require.NoError(t, err)

	other, err := env.store.Get(t.Context(), objectstore.GetRequest{Key: otherKey, Limit: limit})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"other"}}`, string(other.Bytes))

	env.put(flagA, `{"v":"2"}`, baseMs+10*minute)

	_, err = env.store.Get(t.Context(), objectstore.GetRequest{Key: otherKey, ETag: other.ETag, Limit: limit})
	require.ErrorIs(t, err, objectstore.ErrNotModified, "a change in one flag set is not a change of the other")
	assert.Len(t, env.store.Stats(), 2)
}

func TestStore_Get_TableWideKeyCountsNames(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.srv.SetClock(baseMs)
	env.srv.Upsert("", table, pgfake.JSON(flagA, `{"v":"1"}`).InFlagset("x").At(baseMs))
	env.srv.Upsert("", table, pgfake.JSON(flagA, `{"v":"2"}`).InFlagset("y").At(baseMs))

	logger, logs := capturedLogger()
	store := storeOn(t, env.srv.URI(reader, readerPW), func(cfg *postgresstore.Config) { cfg.Logger = logger })

	got, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes), "the definition that sorts last")

	_, err = read(t.Context(), store, keyFlags, got.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Zero(t, store.Stats()[0].Stats.CountMismatches, "two rows of one name are one flag")
	assert.Contains(t, logs.String(), "several rows")
	assert.Zero(t, store.Stats()[0].Stats.DeltaPasses, "a name with several rows is read in full at every pass")
	assert.Equal(t, 2, store.Stats()[0].Stats.FullPasses)
}

func TestStore_Retain(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)
	require.Len(t, env.store.Stats(), 1)

	env.store.Retain([]string{"not-a-key", otherKey})
	assert.Empty(t, env.store.Stats(), "the state of a file that left the configuration is dropped")

	env.store.Retain([]string{fileKey})

	_, err = env.store.Get(t.Context(), objectstore.GetRequest{Key: fileKey, Limit: limit})
	require.NoError(t, err, "the file is read in full again")
	assert.Equal(t, 1, env.stats(t).FullPasses)
}

func TestStore_Get_Config_Timing(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)

	_, err := postgresstore.New(t.Context(), &postgresstore.Config{
		URI:    storekit.NewSecret(srv.URI(reader, readerPW)),
		Timing: deltaset.Config{Overlap: -time.Second},
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Logger: nil,
		Client: nil,
		Columns: postgresstore.Columns{
			FlagName: "",
			Flagset:  "",
			Config:   "",
		},
		CABundlePEM:    nil,
		MinTLSVersion:  0,
		RequestTimeout: 0,
	})
	require.ErrorIs(t, err, deltaset.ErrInvalidConfig)
}
