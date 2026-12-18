//go:build docker

package corehttp_test

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
)

const (
	opsPostgresImage = "postgres:19-alpine"
	opsPostgresBound = 90 * time.Second
	opsPostgresPass  = "ops-planted-secret"
)

// opsPostgresSchema is the DDL of the PostgreSQL exporter page, for the tables of the prefix of these tests. A test
// package cannot read the fixture of another package, so it is written here as the events tests write it.
const opsPostgresSchema = `
CREATE TABLE ` + opsUsagePrefix + `_buckets (
  flag_set text COLLATE "C" NOT NULL, res smallint NOT NULL, bucket_start timestamptz NOT NULL,
  flag text COLLATE "C" NOT NULL, n bigint NOT NULL, expires_at timestamptz NOT NULL,
  PRIMARY KEY (flag_set, res, bucket_start, flag));
CREATE TABLE ` + opsUsagePrefix + `_last (
  flag_set text COLLATE "C" NOT NULL, flag text COLLATE "C" NOT NULL, last_used bigint NOT NULL,
  expires_at timestamptz, PRIMARY KEY (flag_set, flag));`

// opsPostgresUsageURI starts a server, creates the tables, writes the usage with the PostgreSQL exporter and returns
// the URI of the database.
func opsPostgresUsageURI(tb testing.TB) string {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), opsPostgresBound)
	defer cancel()

	ctr, err := postgres.Run(ctx, opsPostgresImage, postgres.WithDatabase("usage"), postgres.WithUsername("root"),
		postgres.WithPassword(opsPostgresPass), postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(tb, ctr)
	require.NoError(tb, err, "the container did not start within %s", opsPostgresBound)

	host, err := ctr.PortEndpoint(ctx, "5432/tcp", "")
	require.NoError(tb, err)

	uri := "postgres://" + url.UserPassword("root", opsPostgresPass).String() + "@" + host + "/usage?sslmode=disable"

	pool, err := pgxpool.New(ctx, uri)
	require.NoError(tb, err)
	tb.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, opsPostgresSchema)
	require.NoError(tb, err)

	exp := &postgresexporter.Exporter{
		Dial:              func() (postgresexporter.Querier, error) { return postgresexporter.NewQuerier(pool), nil },
		TablePrefix:       opsUsagePrefix,
		HourlyRetention:   usagefold.DefaultHourlyRetention,
		DailyRetention:    usagefold.DefaultDailyRetention,
		LastUsedRetention: usagefold.DefaultLastUsedRetention,
		Now:               usageEpoch,
	}

	record := func(flag string, count int64, used time.Time) exporter.ExportableEvent {
		return exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     setName,
			Key:         flag,
			Count:       count,
			LastUsed:    used,
			WindowStart: used.Add(-time.Minute),
			WindowEnd:   used,
		})
	}

	hour := usageEpoch().Add(-time.Hour)

	require.NoError(tb, exp.Export(ctx, []exporter.ExportableEvent{
		record("flag-0", 5, hour),
		record("flag-1", 3, hour.Add(30*time.Minute)),
		record("flag-0", 2, hour.Add(time.Hour-time.Second)),
	}))

	return uri
}

// TestUsageOps_PostgresExporter: the usage routes answer for a flag set whose only usage exporter is of kind
// postgresql, with the same JSON as for the valkey and redis exporters, from rows that the exporter wrote.
func TestUsageOps_PostgresExporter(t *testing.T) {
	t.Parallel()

	rig := opsPostgresUsageRig(t, opsPostgresUsageURI(t))

	tests := []struct {
		name string
		path string
		want string
	}{
		{
			name: "totals", path: opsUsageFlags + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7,"flag-1":3},` +
				`"flagSet":"tenant","exporter":"pgusage","resolution":"hour","partial":false}`,
		},
		{
			name: "counts of one flag", path: opsUsageFlag + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7},` +
				`"flagSet":"tenant","exporter":"pgusage","resolution":"hour","partial":false}`,
		},
		{
			name: "last use of two flags", path: opsUsageLast + "?keys=flag-0&keys=flag-2",
			want: `{"lastUsed":{"flag-0":"{lastA}"},"flagSet":"tenant","exporter":"pgusage"}`,
		},
		{
			name: "flags unused since", path: opsUsageUnused + "?since=" + opsInstant(0),
			want: `{"since":"{mid}","horizon":"{horizon}","flagSet":"tenant","exporter":"pgusage",` +
				`"neverUsed":["flag-2"],"flags":[{"lastUsed":"{lastB}","flag":"flag-1"},` +
				`{"lastUsed":"{lastA}","flag":"flag-0"}]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, body := opsGet(t, rig.opsURL, tt.path, adminKey)
			assert.Equal(t, http.StatusOK, status, body)
			assert.JSONEq(t, opsAnswer(tt.want), body)
			assert.NotContains(t, body, opsPostgresPass)
		})
	}
}
