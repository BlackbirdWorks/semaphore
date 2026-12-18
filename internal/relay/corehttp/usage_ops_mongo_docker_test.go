//go:build docker

package corehttp_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
)

const (
	opsMongoBound = 90 * time.Second
	opsTotals     = "totals"
)

// opsMongoUsageURI starts a server, writes the usage with the MongoDB exporter and returns the URI of the server.
func opsMongoUsageURI(tb testing.TB) string {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), opsMongoBound)
	defer cancel()

	ctr, err := mongodb.Run(ctx, "mongo:9")
	testcontainers.CleanupContainer(tb, ctr)
	require.NoError(tb, err, "the container did not start within %s", opsMongoBound)

	uri, err := ctr.ConnectionString(ctx)
	require.NoError(tb, err)

	exp := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			client, dialErr := mongo.Connect(options.Client().ApplyURI(uri))
			if dialErr != nil {
				return nil, fmt.Errorf("connect: %w", dialErr)
			}

			return mongoexporter.NewDatabase(client, "usagedb"), nil
		},
		KeyPrefix:         opsUsagePrefix,
		Timeout:           opsMongoBound,
		HourlyRetention:   usagefold.DefaultHourlyRetention,
		DailyRetention:    usagefold.DefaultDailyRetention,
		LastUsedRetention: usagefold.DefaultLastUsedRetention,
		Now:               usageEpoch,
	}

	tb.Cleanup(func() { assert.NoError(tb, exp.Close()) })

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

// TestUsageOps_MongoExporter: the usage routes answer for a flag set whose only usage exporter is of kind mongodb,
// with the same JSON as for the other kinds, from documents that the exporter wrote.
func TestUsageOps_MongoExporter(t *testing.T) {
	t.Parallel()

	rig := opsMongoUsageRig(t, opsMongoUsageURI(t))

	tests := []struct {
		name string
		path string
		want string
	}{
		{
			name: opsTotals, path: opsUsageFlags + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7,"flag-1":3},` +
				`"flagSet":"tenant","exporter":"mongousage","resolution":"hour","partial":false}`,
		},
		{
			name: "counts of one flag", path: opsUsageFlag + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7},` +
				`"flagSet":"tenant","exporter":"mongousage","resolution":"hour","partial":false}`,
		},
		{
			name: "last use of two flags", path: opsUsageLast + "?keys=flag-0&keys=flag-2",
			want: `{"lastUsed":{"flag-0":"{lastA}"},"flagSet":"tenant","exporter":"mongousage"}`,
		},
		{
			name: "flags unused since", path: opsUsageUnused + "?since=" + opsInstant(0),
			want: `{"since":"{mid}","horizon":"{horizon}","flagSet":"tenant","exporter":"mongousage",` +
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
		})
	}
}
