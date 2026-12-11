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
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

const (
	region        = "r1"
	bootstrapFile = `version: 2
connections:
  ddb: {type: dynamodb, region: us-east-1}
  src: {type: s3, region: us-east-1, bucket: bkt}
`
	flagSet = "set"
)

func start() time.Time { return time.Date(2099, 6, 15, 10, 10, 0, 0, time.UTC) }

func run(t *testing.T, table *ddbglobal.Table, cmd *usage.RollupCmd) (string, error) {
	t.Helper()

	var out bytes.Buffer

	deps := &usage.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(string) ([]byte, error) { return []byte(bootstrapFile), nil },
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (dynamodbstore.RollUpClient, error) {
			return table.Region(region), nil
		},
		Now: table.Now,
	}

	cmd.Config = "relay.yml"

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
		exporter.NewUsageEvent(flagSet, "flag-a", 4, start(), start().Add(-time.Minute), start()),
		exporter.NewUsageEvent(flagSet, "flag-b", 1, start(), start().Add(-time.Minute), start()),
	}

	require.NoError(t, exp.Export(t.Context(), events))
	require.NoError(t, exp.Close())
	table.Advance(48 * time.Hour)

	return table
}

func TestRollupCmd_Run(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cmd       usage.RollupCmd
		wantErr   error
		wantLines []string
		wantAggs  int
	}{
		{
			name: "folds the hour",
			cmd: usage.RollupCmd{
				Connection: "ddb", From: "2099-06-15T10:00:00Z", Until: "2099-06-15T11:00:00Z",
				FlagSets: []string{flagSet}, Kinds: []string{"hour"},
			},
			wantLines: []string{"buckets folded: 1", "items written: 3"},
			wantAggs:  2,
		},
		{
			name: "a date and both kinds",
			cmd: usage.RollupCmd{
				Connection: "ddb", From: "2099-06-15", Until: "2099-06-16", FlagSets: []string{flagSet},
			},
			wantLines: []string{"buckets folded: 25"},
		},
		{
			name:    "a bad time",
			cmd:     usage.RollupCmd{Connection: "ddb", From: "yesterday", FlagSets: []string{flagSet}},
			wantErr: usage.ErrBadTime,
		},
		{
			name:    "an unknown connection",
			cmd:     usage.RollupCmd{Connection: "nope", From: "2099-06-15", FlagSets: []string{flagSet}},
			wantErr: usage.ErrNoConnection,
		},
		{
			name:    "not a dynamodb connection",
			cmd:     usage.RollupCmd{Connection: "src", From: "2099-06-15", FlagSets: []string{flagSet}},
			wantErr: usage.ErrNotDynamoDB,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			table := counted(t)
			out, err := run(t, table, &tc.cmd)

			if tc.wantErr != nil {
				require.Error(t, err)
				assert.True(t, errors.Is(err, tc.wantErr), err.Error())

				return
			}

			require.NoError(t, err)

			for _, line := range tc.wantLines {
				assert.Contains(t, out, line)
			}

			if tc.wantAggs > 0 {
				reader, rerr := dynamodbstore.New(
					table.Region(region), dynamoschema.DefaultTable, dynamodbstore.WithNow(table.Now),
				)
				require.NoError(t, rerr)

				before := table.Stats(region)
				series, rerr := reader.Counts(
					t.Context(), flagSet, store.Hour, start().Truncate(time.Hour), start().Truncate(time.Hour).Add(time.Hour), nil,
				)
				require.NoError(t, rerr)
				assert.Len(t, series, tc.wantAggs)
				assert.Equal(t, 1, table.Stats(region).Queries-before.Queries, "one query: the aggregates are there")
			}
		})
	}
}
