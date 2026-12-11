//go:build docker

package dynamodbexporter_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// rollHour is the hour of the rows below: it ended long before readNow (the first pass is due), and not so long that
// its final pass is.
const rollSet = "set"

func rollHour() time.Time { return time.Date(2099, 6, 16, 2, 0, 0, 0, time.UTC) }

func rollSeed(t *testing.T, seed exporterSeeder) {
	t.Helper()

	at := rollHour().Add(30 * time.Minute)

	seed.Add(usage.Flag{FlagSet: rollSet, Key: flagA}, at, 4)
	seed.Add(usage.Flag{FlagSet: rollSet, Key: flagA}, at, 3)
	seed.Add(usage.Flag{FlagSet: rollSet, Key: flagB}, at, 5)
}

// The fold on the emulator: real BatchWriteItem, the aggregate partition read by the reader, one query.
func TestDocker_RollUpFoldsAndReads(t *testing.T) {
	t.Parallel()

	tbl, reader, seed := readPair(t, time.Hour)
	rollSeed(t, seed)

	roller, err := dynamodbstore.NewRoller(tbl.client, tbl.name, dynamodbstore.WithNow(readNow))
	require.NoError(t, err)

	report, err := roller.RollUp(t.Context(), &dynamodbstore.RollUpOptions{
		From: rollHour(), Until: rollHour().Add(time.Hour), FlagSets: []string{rollSet},
		Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)
	assert.Equal(t, 3, report.ItemsWritten, "two aggregates and the marker")

	marker := tbl.get(t, dynamoschema.AggHourPK(rollSet, rollHour()), dynamoschema.MarkerSK)
	require.NotNil(t, marker)
	assert.EqualValues(t, dynamoschema.PassDue(rollHour().Add(time.Hour), readNow()), intOf(t, marker, "pass"))

	flag := tbl.get(t, dynamoschema.AggHourPK(rollSet, rollHour()), dynamoschema.AggSK(flagA))
	require.NotNil(t, flag)
	assert.EqualValues(t, 7, intOf(t, flag, "n"))

	series, err := reader.Counts(t.Context(), rollSet, store.Hour, rollHour(), rollHour().Add(time.Hour), nil)
	require.NoError(t, err)

	got := map[string]int64{}
	for _, one := range series {
		got[one.Key] = one.Buckets[0].Count
	}

	assert.Equal(t, map[string]int64{flagA: 7, flagB: 5}, got)

	// a second pass over the unchanged bucket writes nothing
	again, err := roller.RollUp(t.Context(), &dynamodbstore.RollUpOptions{
		From: rollHour(), Until: rollHour().Add(time.Hour), FlagSets: []string{rollSet},
		Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)
	assert.Zero(t, again.ItemsWritten)

	// the aggregate path: a number written into an aggregate directly is the number the reads return, named (the
	// BatchGetItem of the marker and the flag items, with the projection of the reader) and whole (the Query of the
	// aggregate partition), so the answer cannot come from the packed items
	tbl.put(t, map[string]types.AttributeValue{
		"pk": strAttr(dynamoschema.AggHourPK(rollSet, rollHour())), "sk": strAttr(dynamoschema.AggSK(flagA)),
		dynamoschema.AttrN: numAttr(99), dynamoschema.AttrExp: numAttr(readNow().Add(24 * time.Hour).Unix()),
	})

	named, err := reader.Counts(
		t.Context(), rollSet, store.Hour, rollHour(), rollHour().Add(time.Hour), []string{flagA, flagB},
	)
	require.NoError(t, err)
	require.Len(t, named, 2)
	assert.Equal(t, int64(99), named[0].Buckets[0].Count, "named read: the aggregate, not the packed 7")
	assert.Equal(t, int64(5), named[1].Buckets[0].Count)

	whole, err := reader.Counts(t.Context(), rollSet, store.Hour, rollHour(), rollHour().Add(time.Hour), nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{flagA: 99, flagB: 5}, countsOf(whole), "whole set: the aggregate partition")

	// a flag item that is missing while the marker says two: the whole set falls back to the packed items and returns
	// the true numbers; the named read of the flag does too
	_, err = tbl.client.DeleteItem(t.Context(), &dynamodb.DeleteItemInput{
		TableName: aws.String(tbl.name),
		Key: map[string]types.AttributeValue{
			"pk": strAttr(dynamoschema.AggHourPK(rollSet, rollHour())), "sk": strAttr(dynamoschema.AggSK(flagB)),
		},
	})
	require.NoError(t, err)

	whole, err = reader.Counts(t.Context(), rollSet, store.Hour, rollHour(), rollHour().Add(time.Hour), nil)
	require.NoError(t, err)
	assert.Equal(
		t,
		map[string]int64{flagA: 7, flagB: 5},
		countsOf(whole),
		"the packed items: fewer flags than the marker says",
	)

	named, err = reader.Counts(
		t.Context(),
		rollSet,
		store.Hour,
		rollHour(),
		rollHour().Add(time.Hour),
		[]string{flagB},
	)
	require.NoError(t, err)
	assert.Equal(t, int64(5), named[0].Buckets[0].Count, "a flag with no aggregate: its packed items")
}

func countsOf(series []store.KeySeries) map[string]int64 {
	out := map[string]int64{}
	for _, one := range series {
		out[one.Key] = one.Buckets[0].Count
	}

	return out
}

func putClaim(t *testing.T, tbl table, until time.Time) {
	t.Helper()

	tbl.put(t, map[string]types.AttributeValue{
		"pk":                 strAttr(dynamoschema.AggHourPK(rollSet, rollHour())),
		"sk":                 strAttr(dynamoschema.ClaimSK),
		"until":              numAttr(until.Unix()),
		dynamoschema.AttrExp: numAttr(until.Add(time.Hour).Unix()),
	})
}

// The claim condition on the emulator: a live claim keeps the relay from folding, an expired one is taken (and holds
// the bucket for the claim life), and the fold then writes the marker.
func TestDocker_RollUpClaim(t *testing.T) {
	t.Parallel()

	tests := []struct {
		until      time.Time
		name       string
		wantUntil  int64
		wantClaim  int
		wantMarker bool
	}{
		{
			name: "live claim", until: readNow().Add(5 * time.Minute), wantClaim: 1,
			wantUntil: readNow().Add(5 * time.Minute).Unix(),
		},
		{
			name: "expired claim", until: readNow().Add(-time.Minute),
			wantUntil: readNow().Add(dynamoschema.ClaimLife).Unix(), wantMarker: true,
		},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			tbl, _, _ := readPair(t, time.Hour)
			putClaim(t, tbl, row.until)

			roller, err := dynamodbstore.NewRoller(tbl.client, tbl.name, dynamodbstore.WithNow(readNow))
			require.NoError(t, err)

			ticks := make(chan time.Time)
			rollTicks := make(chan time.Time)
			exp := tbl.exporter(t)
			exp.Now = readNow
			exp.Ticks = ticks
			exp.RollUpTicks = rollTicks
			exp.Roller = roller
			exp.Jitter = func(time.Duration) time.Duration { return 0 }

			at := rollHour().Add(30 * time.Minute)
			send(t, exp, exporter.NewUsageEvent(rollSet, flagA, 4, at, at.Add(-time.Minute), at))

			rollTicks <- readNow()

			require.Eventually(t, func() bool { return exp.Stats().RollUpRounds > 0 }, time.Minute, time.Millisecond)

			// the round folds every bucket that is due: only the claimed one is a question here
			stats := exp.Stats()
			assert.Equal(t, row.wantClaim, stats.RollUpSkippedClaim)
			assert.Positive(t, stats.RollUpPasses, "the other due buckets are folded")
			assert.Zero(t, stats.RollUpFailed)

			claim := tbl.get(t, dynamoschema.AggHourPK(rollSet, rollHour()), dynamoschema.ClaimSK)
			require.NotNil(t, claim)
			assert.Equal(t, row.wantUntil, intOf(t, claim, "until"))

			marker := tbl.get(t, dynamoschema.AggHourPK(rollSet, rollHour()), dynamoschema.MarkerSK)
			assert.Equal(t, row.wantMarker, marker != nil)
		})
	}
}
