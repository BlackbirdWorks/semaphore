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
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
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

	roller, err := dynamodbrollup.New(
		tbl.client,
		dynamodbrollup.WithTable(tbl.name),
		dynamodbrollup.WithNow(readNow),
	)
	require.NoError(t, err)

	report, err := roller.RollUp(t.Context(), &dynamodbrollup.RollUpOptions{
		From: rollHour(), Until: rollHour().Add(time.Hour), FlagSets: []string{rollSet},
		Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)
	assert.Equal(t, dynamoschema.Shards+1, report.ItemsWritten, "an item for each shard, and the marker")

	marker := tbl.get(t, dynamoschema.AggHourPK(rollSet, rollHour()), dynamoschema.MarkerSK)
	require.NotNil(t, marker)
	assert.EqualValues(t, dynamoschema.PassDue(rollHour().Add(time.Hour), readNow()), intOf(t, marker, "pass"))

	shardA := dynamoschema.AggShardSK(dynamoschema.Shard(flagA), 0)
	item := tbl.get(t, dynamoschema.AggHourPK(rollSet, rollHour()), shardA)
	require.NotNil(t, item)
	assert.EqualValues(t, 1, intOf(t, item, "parts"))

	counts, okC := item["c"].(*types.AttributeValueMemberM)
	require.True(t, okC)
	assert.Equal(t, numAttr(7), counts.Value[flagA])

	assert.Equal(t, map[string]int64{flagA: 7, flagB: 5}, wholeCounts(t, reader))

	// a second pass over the unchanged bucket writes nothing
	again, err := roller.RollUp(t.Context(), &dynamodbrollup.RollUpOptions{
		From: rollHour(), Until: rollHour().Add(time.Hour), FlagSets: []string{rollSet},
		Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)
	assert.Zero(t, again.ItemsWritten)

	require.NotEqual(t, dynamoschema.Shard(flagA), dynamoschema.Shard(flagB))

	// the aggregate path: a number written into a shard item directly is the number the reads return, named (the
	// BatchGetItem of the first part, with the projection of the reader) and whole (the Query of the aggregate
	// partition), so the answer cannot come from the packed items
	poison := func(part int, gen string, parts int64, totals map[string]int64) {
		held := map[string]types.AttributeValue{}
		for flag, total := range totals {
			held[flag] = numAttr(total)
		}

		tbl.put(t, map[string]types.AttributeValue{
			"pk":                    strAttr(dynamoschema.AggHourPK(rollSet, rollHour())),
			"sk":                    strAttr(dynamoschema.AggShardSK(dynamoschema.Shard(flagA), part)),
			dynamoschema.AttrCounts: &types.AttributeValueMemberM{Value: held},
			dynamoschema.AttrPass:   numAttr(1),
			dynamoschema.AttrAt:     numAttr(100),
			dynamoschema.AttrGen:    strAttr(gen),
			dynamoschema.AttrParts:  numAttr(parts),
			dynamoschema.AttrExp:    numAttr(readNow().Add(24 * time.Hour).Unix()),
		})
	}

	poison(0, "g1", 1, map[string]int64{flagA: 99})

	named, err := reader.Counts(
		t.Context(), rollSet, store.Hour, rollHour(), rollHour().Add(time.Hour), []string{flagA, flagB},
	)
	require.NoError(t, err)
	assert.Equal(
		t,
		map[string]int64{flagA: 99, flagB: 5},
		countsOf(named),
		"named read: the shard items, not the packed 7",
	)
	assert.Equal(t, map[string]int64{flagA: 99, flagB: 5}, wholeCounts(t, reader), "whole set: the aggregate partition")

	// a shard of two parts of one write is one answer (the projection carries parts and gen)
	poison(0, "g1", 2, map[string]int64{flagA: 99})
	poison(1, "g1", 2, map[string]int64{poisonedFlag: 3})
	assert.Equal(
		t, map[string]int64{flagA: 99, flagB: 5, poisonedFlag: 3}, wholeCounts(t, reader), "both parts of one write",
	)

	// parts of two writes are no answer: the shard is read from the packed items (a dropped gen would match)
	poison(1, "g2", 2, map[string]int64{poisonedFlag: 3})
	assert.Equal(t, map[string]int64{flagA: 7, flagB: 5}, wholeCounts(t, reader), "another write (generation): packed")
	poison(1, "g3", 2, map[string]int64{poisonedFlag: 3})
	assert.Equal(t, map[string]int64{flagA: 7, flagB: 5}, wholeCounts(t, reader), "a third write: packed")

	// a shard item that is missing: that shard is read from the packed items, the others from their items
	poison(0, "g1", 1, map[string]int64{flagA: 99})

	_, err = tbl.client.DeleteItem(t.Context(), &dynamodb.DeleteItemInput{
		TableName: aws.String(tbl.name),
		Key: map[string]types.AttributeValue{
			"pk": strAttr(dynamoschema.AggHourPK(rollSet, rollHour())),
			"sk": strAttr(dynamoschema.AggShardSK(dynamoschema.Shard(flagB), 0)),
		},
	})
	require.NoError(t, err)

	assert.Equal(t, map[string]int64{flagA: 99, flagB: 5}, wholeCounts(t, reader), "only the missing shard falls back")

	named, err = reader.Counts(
		t.Context(), rollSet, store.Hour, rollHour(), rollHour().Add(time.Hour), []string{flagB},
	)
	require.NoError(t, err)
	assert.Equal(t, int64(5), named[0].Buckets[0].Count, "a flag with no shard item: its packed items")

	// the confirm pass, and the projection of the marker: every attribute the code reads comes back
	later, err := dynamodbrollup.New(
		tbl.client,
		dynamodbrollup.WithTable(tbl.name),
		dynamodbrollup.WithNow(func() time.Time {
			return dynamoschema.ConfirmPassAt(rollHour().Add(time.Hour)).Add(time.Minute)
		}),
	)
	require.NoError(t, err)

	_, err = later.RollUp(t.Context(), &dynamodbrollup.RollUpOptions{
		From: rollHour(), Until: rollHour().Add(time.Hour), FlagSets: []string{rollSet},
		Kinds: []store.Granularity{store.Hour}, Force: true,
	})
	require.NoError(t, err)

	for _, consistent := range []bool{true, false} {
		read := later.Markers
		if !consistent {
			read = later.PeekMarkers
		}

		markers, errRead := read(t.Context(), []dynamodbrollup.BucketRef{
			{FlagSet: rollSet, Kind: store.Hour, Start: rollHour()},
		})
		require.NoError(t, errRead)
		require.Len(t, markers, 1)
		assert.True(t, markers[0].Found)
		assert.EqualValues(t, dynamoschema.PassConfirm, markers[0].Pass, "pass is projected")
		assert.True(t, markers[0].Final, "final is projected")
		assert.True(t, markers[0].Confirmed, "confirmed is projected")
		assert.False(t, markers[0].At.IsZero(), "at is projected")
	}
}

func wholeCounts(t *testing.T, reader *dynamodbstore.Store) map[string]int64 {
	t.Helper()

	series, err := reader.Counts(t.Context(), rollSet, store.Hour, rollHour(), rollHour().Add(time.Hour), nil)
	require.NoError(t, err)

	return countsOf(series)
}

// poisonedFlag is a flag that no packed item holds: it can only come from a shard item.
const poisonedFlag = "poisoned-x"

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

			roller, err := dynamodbrollup.New(
				tbl.client,
				dynamodbrollup.WithTable(tbl.name),
				dynamodbrollup.WithNow(readNow),
			)
			require.NoError(t, err)

			ticks := make(chan time.Time)
			rollTicks := make(chan time.Time)
			exp := tbl.exporter(t)
			exp.Now = readNow
			exp.Ticks = ticks
			exp.RollUpTicks = rollTicks
			exp.Roller = roller
			exp.Jitter = func(time.Duration) time.Duration { return 0 }

			used := rollHour().Add(30 * time.Minute)
			send(t, exp, exporter.NewUsageEvent(&exporter.UsageEventParams{
				FlagSet:     rollSet,
				Key:         flagA,
				Count:       4,
				LastUsed:    used,
				WindowStart: used.Add(-time.Minute),
				WindowEnd:   used,
			}))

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
