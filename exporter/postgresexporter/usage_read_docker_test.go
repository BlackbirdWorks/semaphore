//go:build docker

package postgresexporter_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// exporterSeeder writes through the real exporter: every Add is one flush.
type exporterSeeder struct {
	tb  testing.TB
	exp *postgresexporter.Exporter
}

// databases hands out a database of its own to every case of the contract, with the tables of the fixture.
type databases struct {
	admin *pgxpool.Pool
	uri   string
	next  atomic.Int32
	// locale gives the key columns of the tables a locale collation instead of the "C" of the guide.
	locale bool
}

// readNow is the one instant of the read tests: the clock of the exporter and of the reader. The contract writes
// around the 15th of June 2099.
func readNow() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

func (s exporterSeeder) Add(flag usage.Flag, when time.Time, count int64) {
	s.tb.Helper()

	ctx, cancel := context.WithTimeout(s.tb.Context(), bound)
	defer cancel()

	require.NoError(s.tb, s.exp.Export(ctx, []exporter.ExportableEvent{
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     flag.FlagSet,
			Key:         flag.Key,
			Count:       count,
			LastUsed:    when,
			WindowStart: when.Add(-time.Minute),
			WindowEnd:   when,
		}),
	}))
}

func (d *databases) fresh(t *testing.T) *pgxpool.Pool {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	name := fmt.Sprintf("case%d", d.next.Add(1))
	_, err := d.admin.Exec(ctx, "CREATE DATABASE "+name)
	require.NoError(t, err)

	pool := openPool(t, strings.Replace(d.uri, "/usage?", "/"+name+"?", 1))

	if d.locale {
		createLocaleTables(t, pool)
	} else {
		createTables(t, pool)
	}

	return pool
}

// storeOn builds the exporter and the adapter on one pool of a fresh database.
func (d *databases) storeOn(t *testing.T, lastUsedRetention time.Duration) (*postgresstore.Store, exporterSeeder) {
	t.Helper()

	pool := d.fresh(t)

	exp := &postgresexporter.Exporter{
		Dial:              func() (postgresexporter.Querier, error) { return postgresexporter.NewQuerier(pool), nil },
		Now:               readNow,
		HourlyRetention:   usagefold.DefaultHourlyRetention,
		DailyRetention:    usagefold.DefaultDailyRetention,
		LastUsedRetention: lastUsedRetention,
	}

	// the pool is closed by the cleanup of openPool, after the exporter: the exporter must not close it first
	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	reader, err := postgresstore.New(pool.Query, postgresstore.WithNow(readNow))
	require.NoError(t, err)

	return reader, exporterSeeder{tb: t, exp: exp}
}

func newDatabases(t *testing.T) *databases {
	t.Helper()

	uri := startDatabase(t)

	return &databases{admin: openPool(t, uri), uri: uri}
}

// newLocaleDatabases is [newDatabases] with key columns of a locale collation.
func newLocaleDatabases(t *testing.T) *databases {
	t.Helper()

	dbs := newDatabases(t)
	dbs.locale = true

	return dbs
}

// TestStore_ContractRealServer runs the contract that every store passes on a real server, with rows written by the
// real exporter: the reader and the writer agree on the resolution, the seconds, the expiry and the NULL that means
// "never".
func TestStore_ContractRealServer(t *testing.T) {
	t.Parallel()

	dbs := newDatabases(t)

	for name, retention := range map[string]time.Duration{
		"last use never expires": 0, "last use expires later": usagefold.DefaultLastUsedRetention,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			usagetest.RunStoreContract(t, func(t *testing.T) (usage.Store, usagetest.Seeder) {
				t.Helper()

				return dbs.storeOn(t, retention)
			})
		})
	}
}

// TestStore_ContractRealServer_LocaleColumns runs the contract on tables whose key columns carry a locale collation,
// not the "C" of the guide: the reader orders and compares keys bytewise whatever the columns say.
func TestStore_ContractRealServer_LocaleColumns(t *testing.T) {
	t.Parallel()

	dbs := newLocaleDatabases(t)

	usagetest.RunStoreContract(t, func(t *testing.T) (usage.Store, usagetest.Seeder) {
		t.Helper()

		return dbs.storeOn(t, 0)
	})
}

// TestStore_RealServer_Expiry: rows past their expiry are left out whether or not the exporter deleted them yet.
func TestStore_RealServer_Expiry(t *testing.T) {
	t.Parallel()

	dbs := newDatabases(t)
	pool := dbs.fresh(t)
	clock := newClock(readNow())

	exp := &postgresexporter.Exporter{
		Dial:            func() (postgresexporter.Querier, error) { return postgresexporter.NewQuerier(pool), nil },
		Now:             clock.Now,
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	reader, err := postgresstore.New(pool.Query, postgresstore.WithNow(clock.Now))
	require.NoError(t, err)

	used := readNow().Add(-10 * time.Minute)
	ctx, cancel := context.WithTimeout(t.Context(), bound)

	defer cancel()

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usageEvent("s", "f", 4, used)}))

	hourly := func() int64 {
		series, countErr := reader.Counts(
			ctx,
			"s",
			usage.Hour,
			used.Truncate(time.Hour),
			used.Add(time.Hour),
			[]string{"f"},
		)
		require.NoError(t, countErr)

		return series[0].Buckets[0].Count
	}
	last := func() bool {
		got, lastErr := reader.LastUsed(ctx, "s", []string{"f"})
		require.NoError(t, lastErr)

		return got[0].Seen
	}

	assert.Equal(t, int64(4), hourly())
	assert.True(t, last())

	clock.Advance(
		90 * time.Minute,
	) // past the hourly bucket (one hour after its end), before the last use (three hours)
	assert.Equal(t, int64(0), hourly(), "the bucket expired, the server still holds the row")
	assert.True(t, last())

	clock.Advance(4 * time.Hour)
	assert.False(t, last(), "the last use expired")
}

// TestStore_RealServer_MissingTables: a reader on a database with no tables gets the code of the server and no table
// name.
func TestStore_RealServer_MissingTables(t *testing.T) {
	t.Parallel()

	pool := openPool(t, startDatabase(t))

	reader, err := postgresstore.New(pool.Query, postgresstore.WithNow(readNow))
	require.NoError(t, err)

	_, err = reader.LastUsed(t.Context(), "s", nil)
	require.ErrorIs(t, err, store.ErrReplied)
	require.ErrorContains(t, err, "42P01")
	assert.NotContains(t, err.Error(), "semaphore_usage")
}

// TestStore_RealServer_PoisonKeys: a key that PostgreSQL text cannot hold (a NUL byte, invalid UTF-8) is answered as
// absent, with no statement that the server would refuse (SQLSTATE 22021).
func TestStore_RealServer_PoisonKeys(t *testing.T) {
	t.Parallel()

	reader, _ := newDatabases(t).storeOn(t, usagefold.DefaultLastUsedRetention)
	poison := []string{"a\x00b", "\xff\xfe"}
	start := readNow().Truncate(time.Hour)

	counts, err := reader.Counts(t.Context(), "set", store.Hour, start, start.Add(time.Hour), poison)
	require.NoError(t, err)
	require.Len(t, counts, len(poison))

	for i, series := range counts {
		assert.Equal(t, poison[i], series.Key)
		assert.Equal(t, []store.Bucket{{Start: start}}, series.Buckets, "a zero bucket, not an error")
	}

	last, err := reader.LastUsed(t.Context(), "set", poison)
	require.NoError(t, err)

	for _, entry := range last {
		assert.False(t, entry.Seen, "a poison key was never used")
	}
}
