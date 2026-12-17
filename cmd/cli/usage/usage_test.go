package usage_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/usage"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

var errConnect = errors.New("connect failed")

const (
	region        = "r1"
	bootstrapFile = `version: 2
connections:
  ddb: {type: dynamodb, region: us-east-1}
  src: {type: s3, region: us-east-1, bucket: bkt}
`
	flagSet         = "set"
	connDDB         = "ddb"
	day15           = "2099-06-15"
	bootCfg         = "relay.yml"
	oneBucketFolded = "buckets folded: 1"
	hour10          = "2099-06-15T10:00:00Z"
	hour11          = "2099-06-15T11:00:00Z"
	day16           = "2099-06-16"
	kindHr          = "hour"
)

func start() time.Time { return time.Date(2099, 6, 15, 10, 10, 0, 0, time.UTC) }

func run(t *testing.T, table *ddbglobal.Table, cmd *usage.RollupCmd) (string, error) {
	t.Helper()

	var out bytes.Buffer

	deps := &usage.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(string) ([]byte, error) { return []byte(bootstrapFile), nil },
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (dynamodbrollup.Client, error) {
			return table.Region(region), nil
		},
		Now: table.Now,
	}

	cmd.Config = bootCfg

	err := cmd.Run(t.Context(), &helper.Streams{Stdout: &out, Stderr: &out}, deps)

	return out.String(), err
}

func counted(t *testing.T) *ddbglobal.Table {
	t.Helper()

	table := ddbglobal.New(start(), region)
	exp := &dynamodbexporter.Exporter{
		Client: table.Region(region), Now: table.Now, Table: dynamoschema.DefaultTable,
		HourlyRetention: 168 * time.Hour, DailyRetention: 720 * time.Hour, LastUsedRetention: 24 * time.Hour,
	}

	events := []exporter.ExportableEvent{
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     flagSet,
			Key:         "flag-a",
			Count:       4,
			LastUsed:    start(),
			WindowStart: start().Add(-time.Minute),
			WindowEnd:   start(),
		}),
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     flagSet,
			Key:         "flag-b",
			Count:       1,
			LastUsed:    start(),
			WindowStart: start().Add(-time.Minute),
			WindowEnd:   start(),
		}),
	}

	require.NoError(t, exp.Export(t.Context(), events))
	require.NoError(t, exp.Close())
	table.Advance(48 * time.Hour)

	return table
}

func TestRollupCmd_Run(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		wantLines []string
		cmd       usage.RollupCmd
		wantAggs  int
	}{
		{
			name: "folds the hour",
			cmd: usage.RollupCmd{
				Connection: connDDB, From: hour10, Until: hour11,
				FlagSets: []string{flagSet}, Kinds: []string{kindHr},
			},
			wantLines: []string{oneBucketFolded, "items written: 257"},
			wantAggs:  2,
		},
		{
			name: "a time without a zone is UTC",
			cmd: usage.RollupCmd{
				Connection: connDDB, From: "2099-06-15T10:00:00", Until: "2099-06-15T11:00:00",
				FlagSets: []string{flagSet}, Kinds: []string{kindHr},
			},
			wantLines: []string{oneBucketFolded, "items written: 257"},
			wantAggs:  2,
		},
		{
			name: "a date and both kinds",
			cmd: usage.RollupCmd{
				Connection: connDDB, From: day15, Until: day16, FlagSets: []string{flagSet},
			},
			wantLines: []string{"buckets folded: 25"},
		},
		{
			name: "the day, with a table name",
			cmd: usage.RollupCmd{
				Connection: connDDB,
				Table:      "other_table",
				From:       day15,
				Until:      day16,
				FlagSets:   []string{flagSet},
				Kinds:      []string{"day"},
			},
			wantLines: []string{oneBucketFolded, "buckets done: 0"},
		},
		{
			name: "until now",
			cmd: usage.RollupCmd{
				Connection: connDDB, From: hour10, FlagSets: []string{flagSet}, Kinds: []string{kindHr},
			},
			wantLines: []string{"buckets folded: 46", "buckets waiting: 3"},
		},
		{
			name:    "a bad until",
			cmd:     usage.RollupCmd{Connection: connDDB, From: day15, Until: "tomorrow", FlagSets: []string{flagSet}},
			wantErr: usage.ErrBadTime,
		},
		{
			name: "a window that ends before it starts",
			cmd: usage.RollupCmd{
				Connection: connDDB,
				From:       day16,
				Until:      day15,
				FlagSets:   []string{flagSet},
			},
			wantErr: store.ErrInvalidPeriod,
		},
		{
			name:    "no flag set",
			cmd:     usage.RollupCmd{Connection: connDDB, From: day15},
			wantErr: dynamodbrollup.ErrNoFlagSets,
		},
		{
			name:    "a bad time",
			cmd:     usage.RollupCmd{Connection: connDDB, From: "yesterday", FlagSets: []string{flagSet}},
			wantErr: usage.ErrBadTime,
		},
		{
			name:    "an unknown connection",
			cmd:     usage.RollupCmd{Connection: "nope", From: day15, FlagSets: []string{flagSet}},
			wantErr: usage.ErrNoConnection,
		},
		{
			name:    "not a dynamodb connection",
			cmd:     usage.RollupCmd{Connection: "src", From: day15, FlagSets: []string{flagSet}},
			wantErr: usage.ErrNotDynamoDB,
		},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			table := counted(t)
			out, err := run(t, table, &row.cmd)

			if row.wantErr != nil {
				require.Error(t, err)
				assert.ErrorIs(t, err, row.wantErr)

				return
			}

			require.NoError(t, err)

			for _, line := range row.wantLines {
				assert.Contains(t, out, line)
			}

			if row.wantAggs > 0 {
				reader, rerr := dynamodbstore.New(
					table.Region(region),
					dynamodbstore.WithTable(dynamoschema.DefaultTable),
					dynamodbstore.WithNow(table.Now),
				)
				require.NoError(t, rerr)

				// a marker is trusted once it is older than the replication margin
				table.Advance(dynamoschema.ReplicationMargin + time.Minute)

				hour := start().Truncate(time.Hour)
				before := table.Stats(region)
				series, rerr := reader.Counts(
					t.Context(), flagSet, store.Hour, hour, hour.Add(time.Hour), nil,
				)
				require.NoError(t, rerr)
				assert.Len(t, series, row.wantAggs)
				assert.Equal(t, 1, table.Stats(region).Queries-before.Queries, "one query: the aggregates are there")
			}
		})
	}
}

// A second run finds every bucket covered by its marker; --force folds them again.
func TestRollupCmd_Run_Force(t *testing.T) {
	t.Parallel()

	window := usage.RollupCmd{
		Connection: connDDB, From: hour10, Until: hour11,
		FlagSets: []string{flagSet}, Kinds: []string{kindHr},
	}
	table := counted(t)

	out, err := run(t, table, &window)
	require.NoError(t, err)
	assert.Contains(t, out, oneBucketFolded)

	again := window

	out, err = run(t, table, &again)
	require.NoError(t, err)
	assert.Contains(t, out, "buckets done: 1")
	assert.Contains(t, out, "buckets folded: 0")

	forced := window
	forced.Force = true

	out, err = run(t, table, &forced)
	require.NoError(t, err)
	assert.Contains(t, out, oneBucketFolded)
	assert.Contains(t, out, "buckets done: 0")
	assert.Contains(t, out, "items written: 1", "only the marker differs")
}

// A table with no counts at all is folded to empty buckets.
func TestRollupCmd_Run_EmptyTable(t *testing.T) {
	t.Parallel()

	table := ddbglobal.New(start(), region)
	table.Advance(48 * time.Hour)

	out, err := run(t, table, &usage.RollupCmd{
		Connection: connDDB, From: hour10, Until: hour11,
		FlagSets: []string{flagSet}, Kinds: []string{kindHr},
	})
	require.NoError(t, err)
	assert.Contains(t, out, oneBucketFolded)
	assert.Contains(t, out, "items written: 1")
}

type failingWriter struct{}

var errDiskFull = errors.New("disk full")

func (failingWriter) Write([]byte) (int, error) { return 0, errDiskFull }

// The roll-up is done but its report cannot be written: the command fails, and says the roll-up completed.
func TestRollupCmd_Run_ReportWriteFails(t *testing.T) {
	t.Parallel()

	table := ddbglobal.New(start(), region)
	table.Advance(48 * time.Hour)

	deps := &usage.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(string) ([]byte, error) { return []byte(bootstrapFile), nil },
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (dynamodbrollup.Client, error) {
			return table.Region(region), nil
		},
		Now: table.Now,
	}

	cmd := &usage.RollupCmd{
		Config: bootCfg, Connection: connDDB, From: hour10, Until: hour11,
		FlagSets: []string{flagSet}, Kinds: []string{kindHr},
	}

	err := cmd.Run(t.Context(), &helper.Streams{Stdout: failingWriter{}, Stderr: failingWriter{}}, deps)
	require.ErrorIs(t, err, errDiskFull)
	assert.Contains(t, err.Error(), "roll-up completed")
}

// A client that cannot be made fails the command with the name of the connection.
func TestRollupCmd_Run_ConnectError(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	deps := &usage.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(string) ([]byte, error) { return []byte(bootstrapFile), nil },
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (dynamodbrollup.Client, error) {
			return nil, errConnect
		},
	}

	cmd := &usage.RollupCmd{Config: bootCfg, Connection: connDDB, From: day15, FlagSets: []string{flagSet}}

	err := cmd.Run(t.Context(), &helper.Streams{Stdout: &out, Stderr: &out}, deps)
	require.ErrorIs(t, err, errConnect)
	assert.Contains(t, err.Error(), `connection "ddb"`)
}

// HelpVars gives every variable that the help tags use.
func TestHelpVars(t *testing.T) {
	t.Parallel()

	vars := usage.HelpVars()
	for _, name := range []string{"helpUsage", "helpUsageRollup", "helpUsageForce", "helpUsageKind"} {
		assert.NotEmpty(t, vars[name], name)
	}
}

// Without a Connect seam the command builds the client with the connection factory of the relay (a client builds with
// no call); the context is already over, so the fold fails at its first request, without touching a network.
func TestRollupCmd_Run_FactoryClient(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	deps := &usage.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(string) ([]byte, error) { return []byte(bootstrapFile), nil },
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	cmd := &usage.RollupCmd{
		Config: bootCfg, Connection: connDDB, From: "2000-01-01", Until: "2000-01-02", FlagSets: []string{flagSet},
	}

	err := cmd.Run(ctx, &helper.Streams{Stdout: &out, Stderr: &out}, deps)
	require.ErrorIs(t, err, context.Canceled)
}
