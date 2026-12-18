//go:build docker

package postgresexporter_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	postgresImage = "postgres:19-alpine"
	bound         = 90 * time.Second
)

// startDatabase starts a server and returns the URI of its database. The container is removed when the test ends.
func startDatabase(t *testing.T) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	ctr, err := postgres.Run(ctx, postgresImage, postgres.WithDatabase("usage"), postgres.WithUsername("root"),
		postgres.WithPassword("root-planted-secret"), postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", bound)

	host, err := ctr.PortEndpoint(ctx, "5432/tcp", "")
	require.NoError(t, err)

	return "postgres://" + url.UserPassword("root", "root-planted-secret").String() + "@" + host +
		"/usage?sslmode=disable"
}

// openPool opens a pool on the database; it is closed when the test ends.
func openPool(t *testing.T, uri string) *pgxpool.Pool {
	t.Helper()

	pool, err := pgxpool.New(t.Context(), uri)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

// createTables runs the statements the guide shows, from the fixture the guide test compares with the page.
func createTables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	_, err := pool.Exec(ctx, fixture.ReadString(t, fixturesFS, "schema.sql"))
	require.NoError(t, err)
}

// createLocaleTables is [createTables] with a locale collation on the columns (the ICU root locale, which the alpine
// image has, unlike the libc locales: its default collation is bytewise): the statements of the guide with their
// COLLATE "C" replaced.
func createLocaleTables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	schema := strings.ReplaceAll(fixture.ReadString(t, fixturesFS, "schema.sql"), `COLLATE "C"`, `COLLATE "und-x-icu"`)

	_, err := pool.Exec(ctx, schema)
	require.NoError(t, err)
}

// newDatabase starts a server with the tables and returns an exporter on its own pool with the clock, and a pool to
// read the rows back.
func newDatabase(t *testing.T, clock *testClock, withTables bool) (*postgresexporter.Exporter, *pgxpool.Pool) {
	t.Helper()

	uri := startDatabase(t)
	admin := openPool(t, uri)

	if withTables {
		createTables(t, admin)
	}

	return newPoolExporter(t, uri, clock), admin
}

func newPoolExporter(t *testing.T, uri string, clock *testClock) *postgresexporter.Exporter {
	t.Helper()

	exp := &postgresexporter.Exporter{
		Dial: func() (postgresexporter.Querier, error) {
			pool, err := pgxpool.New(context.Background(), uri)
			if err != nil {
				return nil, fmt.Errorf("pool: %w", err)
			}

			return postgresexporter.NewQuerier(pool), nil
		},
		Now: clock.Now, HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	return exp
}

func export(t *testing.T, exp *postgresexporter.Exporter, events ...exporter.ExportableEvent) error {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	err := exp.Export(ctx, events)
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}

	return nil
}

func count(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	var n int64

	require.NoError(t, pool.QueryRow(ctx, query, args...).Scan(&n))

	return n
}

func TestExporter_Export_RealServer_CountsAdd(t *testing.T) {
	t.Parallel()

	clock := newClock(now())
	exp, admin := newDatabase(t, clock, true)
	used := now().Add(-30 * time.Second)

	require.NoError(t, export(t, exp, usageEvent("s", "f", 2, used), usageEvent("s", "f", 3, used.Add(-time.Second)),
		usageEvent("s", "g", 1, used)))
	require.NoError(t, export(t, exp, usageEvent("s", "f", 4, used)), "a second flush adds up")

	const sum = "SELECT COALESCE(sum(n), 0) FROM semaphore_usage_buckets WHERE flag_set = 's' AND flag = $1 AND res = $2"

	assert.Equal(t, int64(9), count(t, admin, sum, "f", 1))
	assert.Equal(t, int64(9), count(t, admin, sum, "f", 2))
	assert.Equal(t, int64(1), count(t, admin, sum, "g", 1))
	assert.Equal(
		t,
		int64(4),
		count(t, admin, "SELECT count(*) FROM semaphore_usage_buckets"),
		"a row for each flag and resolution",
	)

	hourStart := used.Truncate(time.Hour)
	assert.Equal(t, int64(2), count(t, admin,
		"SELECT count(*) FROM semaphore_usage_buckets WHERE res = 1 AND bucket_start = $1 AND expires_at = $2",
		hourStart, hourStart.Add(2*time.Hour)))
}

func TestExporter_Export_RealServer_LastUseNeverMovesBack(t *testing.T) {
	t.Parallel()

	clock := newClock(now())
	exp, admin := newDatabase(t, clock, true)
	newer, older := now().Add(-10*time.Second), now().Add(-5*time.Minute)

	require.NoError(t, export(t, exp, usageEvent("s", "f", 1, newer)))
	clock.Advance(time.Minute)
	require.NoError(t, export(t, exp, usageEvent("s", "f", 1, older)))

	assert.Equal(t, newer.Unix(), count(t, admin, "SELECT last_used FROM semaphore_usage_last WHERE flag = 'f'"))
	assert.Equal(t, int64(1), count(
		t,
		admin,
		"SELECT count(*) FROM semaphore_usage_last WHERE flag = 'f' AND expires_at = $1",
		now().Add(time.Minute+3*time.Hour),
	),
		"the expiry moved forward with the later flush")

	clock.Advance(-30 * time.Minute)
	require.NoError(t, export(t, exp, usageEvent("s", "f", 1, older)))
	assert.Equal(t, int64(1), count(
		t,
		admin,
		"SELECT count(*) FROM semaphore_usage_last WHERE flag = 'f' AND expires_at = $1",
		now().Add(time.Minute+3*time.Hour),
	),
		"an earlier expiry never replaces a later one")
}

func TestExporter_Export_RealServer_ExpiryDelete(t *testing.T) {
	t.Parallel()

	clock := newClock(now())
	exp, admin := newDatabase(t, clock, true)

	require.NoError(t, export(t, exp, usageEvent("s", "old", 1, now().Add(-time.Second))))

	// the hourly bucket of "old" ends at 12:00 and lives an hour more; the daily one lives until the day ends plus two
	// hours; its last use lives three hours after its flush
	clock.Advance(2*time.Hour + time.Second)
	require.NoError(t, export(t, exp, usageEvent("s", "fresh", 1, clock.Now().Add(-time.Second))))

	query := "SELECT count(*) FROM semaphore_usage_buckets WHERE flag = $1 AND res = $2"

	assert.Zero(t, count(t, admin, query, "old", 1), "the hourly bucket expired and is deleted")
	assert.Equal(t, int64(1), count(t, admin, query, "old", 2), "the daily bucket has not expired")
	assert.Equal(t, int64(1), count(t, admin, query, "fresh", 1))
	assert.Equal(t, int64(1), count(t, admin, "SELECT count(*) FROM semaphore_usage_last WHERE flag = 'fresh'"))
	assert.Equal(t, int64(1), count(t, admin, "SELECT count(*) FROM semaphore_usage_last WHERE flag = 'old'"),
		"the last use of old lives three hours after its flush, which is not over")

	clock.Advance(time.Hour)
	require.NoError(t, export(t, exp, usageEvent("s", "fresh", 1, clock.Now().Add(-time.Second))))
	assert.Zero(t, count(t, admin, "SELECT count(*) FROM semaphore_usage_last WHERE flag = 'old'"),
		"an hour later the delete ran again: the last use of old is past its expiry")
}

func TestExporter_Export_RealServer_MissingTables(t *testing.T) {
	t.Parallel()

	exp, _ := newDatabase(t, newClock(now()), false)

	err := export(t, exp, usageEvent("s", "f", 1, now().Add(-time.Second)))
	require.ErrorIs(t, err, postgresexporter.ErrMissingTables)
	assert.NotContains(t, err.Error(), "semaphore_usage")
	assert.NotContains(t, err.Error(), "127.0.0.1")
}

func TestExporter_Export_RealServer_RefusedPrivilege(t *testing.T) {
	t.Parallel()

	uri := startDatabase(t)
	admin := openPool(t, uri)
	createTables(t, admin)

	_, err := admin.Exec(t.Context(), "CREATE ROLE reader LOGIN PASSWORD 'reader-planted-secret'")
	require.NoError(t, err)

	_, err = admin.Exec(t.Context(), "GRANT SELECT ON semaphore_usage_buckets, semaphore_usage_last TO reader")
	require.NoError(t, err)

	readerURI := "postgres://reader:" + testsecret.Decode(
		"cmVhZGVyLXBsYW50ZWQtc2VjcmV0",
	) + "@" + uri[len("postgres://root:"+testsecret.Decode("cm9vdC1wbGFudGVkLXNlY3JldA==")+"@"):]
	exp := newPoolExporter(t, readerURI, newClock(now()))

	err = export(t, exp, usageEvent("s", "f", 1, now().Add(-time.Second)))
	require.ErrorIs(t, err, store.ErrReplied)
	assert.Contains(t, err.Error(), "42501")
	assert.NotContains(t, err.Error(), "reader")
	assert.NotContains(t, err.Error(), "semaphore_usage")
}

// Two exporters that flush the same keys at once, in the order the exporter sorts them, never deadlock.
func TestExporter_Export_RealServer_ConcurrentOverlap(t *testing.T) {
	t.Parallel()

	clock := newClock(now())
	first, admin := newDatabase(t, clock, true)
	uri := admin.Config().ConnString()
	second := newPoolExporter(t, uri, clock)

	used := now().Add(-time.Second)
	flags := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	events := func(reverse bool) []exporter.ExportableEvent {
		out := make([]exporter.ExportableEvent, 0, len(flags))

		for i := range flags {
			flag := flags[i]
			if reverse {
				flag = flags[len(flags)-1-i]
			}

			out = append(out, usageEvent("s", flag, 1, used))
		}

		return out
	}

	const rounds = 10

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	var group sync.WaitGroup

	errs := make(chan error, 2*rounds)

	for _, side := range []struct {
		exp     *postgresexporter.Exporter
		reverse bool
	}{{first, false}, {second, true}} {
		group.Go(func() {
			for range rounds {
				errs <- side.exp.Export(ctx, events(side.reverse))
			}
		})
	}

	done := make(chan struct{})

	go func() {
		group.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		require.Fail(t, "the flushes did not finish within the bound: a deadlock")
	}

	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	assert.Equal(t, int64(2*rounds*len(flags)), count(t, admin,
		"SELECT sum(n) FROM semaphore_usage_buckets WHERE res = 1"), "every count of both exporters is in")
}

// A flag key that PostgreSQL text cannot hold does not fail the flush: the good keys of the same batch are stored.
func TestExporter_Export_RealServer_PoisonKey(t *testing.T) {
	t.Parallel()

	clock := newClock(now())
	exp, admin := newDatabase(t, clock, true)
	used := now().Add(-30 * time.Second)

	require.NoError(t, export(t, exp, usageEvent("s", "good", 2, used), usageEvent("s", "a\x00b", 7, used),
		usageEvent("s", "also-good", 3, used), usageEvent("s", "a\xffb", 1, used)))

	const sum = "SELECT COALESCE(sum(n), 0) FROM semaphore_usage_buckets WHERE flag_set = 's' AND flag = $1 AND res = 1"

	assert.Equal(t, int64(2), count(t, admin, sum, "good"))
	assert.Equal(t, int64(3), count(t, admin, sum, "also-good"))
	assert.Equal(
		t,
		int64(4),
		count(t, admin, "SELECT count(*) FROM semaphore_usage_buckets"),
		"two flags, two resolutions",
	)
	assert.Equal(t, int64(2), count(t, admin, "SELECT count(*) FROM semaphore_usage_last"))
}

// A flag key that no index entry can hold does not fail the flush: the good keys of the same batch are stored. The
// key is made of bytes that do not compress; the same key fails the statement on the server when it is not left out.
func TestExporter_Export_RealServer_OversizedKey(t *testing.T) {
	t.Parallel()

	clock := newClock(now())
	exp, admin := newDatabase(t, clock, true)
	used := now().Add(-30 * time.Second)

	long := make([]byte, 3000)
	_, err := rand.Read(long)
	require.NoError(t, err)

	for i := range long {
		long[i] = 0x21 + long[i]%94
	}

	require.NoError(t, export(t, exp, usageEvent("s", "good", 2, used), usageEvent("s", string(long), 7, used),
		usageEvent("s", "also-good", 3, used)))

	assert.Equal(
		t,
		int64(4),
		count(t, admin, "SELECT count(*) FROM semaphore_usage_buckets"),
		"two flags, two resolutions",
	)
	assert.Equal(t, int64(2), count(t, admin, "SELECT count(*) FROM semaphore_usage_last"))
}
