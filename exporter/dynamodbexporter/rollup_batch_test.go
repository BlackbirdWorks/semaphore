package dynamodbexporter_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

// leaving returns the last item of every batch it is asked to write as unprocessed, for the first rounds calls (all of
// them when rounds is negative), and passes the rest to the model.
type leaving struct {
	*ddbglobal.Client

	rounds int64
	calls  atomic.Int64
}

func (l *leaving) BatchWriteItem(
	ctx context.Context, input *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	call := l.calls.Add(1)
	if l.rounds >= 0 && call > l.rounds {
		out, err := l.Client.BatchWriteItem(ctx, input, opts...)

		return out, wrapped(err)
	}

	kept := map[string][]types.WriteRequest{}
	left := map[string][]types.WriteRequest{}

	for table, requests := range input.RequestItems {
		kept[table] = requests[:len(requests)-1]
		left[table] = requests[len(requests)-1:]
	}

	out, err := l.Client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: kept}, opts...)
	if err != nil {
		return nil, wrapped(err)
	}

	out.UnprocessedItems = left

	return out, nil
}

func markers(w *world, region string) int {
	count := 0

	for _, held := range w.table.Items(region) {
		//nolint:errcheck // optional type assertion in test fake or helper
		if sortKey, _ := held["sk"].(*types.AttributeValueMemberS); sortKey != nil &&
			sortKey.Value == dynamoschema.MarkerSK {
			count++
		}
	}

	return count
}

// shards counts the aggregate shard items (not the marker, not the claim) that the model holds in a region.
func shards(w *world, region string) int {
	count := 0

	for _, held := range w.table.Items(region) {
		//nolint:errcheck // optional type assertion in test fake or helper
		partition, _ := held["pk"].(*types.AttributeValueMemberS)
		//nolint:errcheck // optional type assertion in test fake or helper
		sortKey, _ := held["sk"].(*types.AttributeValueMemberS)

		if partition == nil || sortKey == nil || !strings.HasPrefix(partition.Value, "u4#") {
			continue
		}

		if _, _, ok := dynamoschema.ParseAggShardSK(sortKey.Value); ok {
			count++
		}
	}

	return count
}

func TestRollUp_UnprocessedItems(t *testing.T) {
	t.Parallel()

	// the reference: the shard items a fold without any unprocessed item writes
	reference := newWorld()
	reference.seed(t, 30)
	reference.table.Advance(firstPass())

	_, refErr := reference.rollUp(t, reference.table.Region(eastRegion))
	require.NoError(t, refErr)

	wantShards := shards(reference, eastRegion)
	require.Positive(t, wantShards)

	tests := []struct {
		name        string
		rounds      int64
		wantMarkers int
		wantErr     bool
		wantAll     bool
	}{
		{name: "left twice, then written", rounds: 2, wantMarkers: 1, wantAll: true},
		{name: "left for ever: no marker", rounds: -1, wantErr: true, wantMarkers: 0},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			w := newWorld()
			want := w.seed(t, 30)
			w.table.Advance(firstPass())

			client := &leaving{Client: w.table.Region(eastRegion), rounds: row.rounds}
			_, err := w.rollUp(t, client)

			assert.Equal(t, row.wantErr, err != nil)
			assert.Equal(t, row.wantMarkers, markers(w, eastRegion))

			if row.wantAll {
				assert.Equal(t, wantShards, shards(w, eastRegion), "every withheld shard item was written in the end")
			}

			assert.Equal(t, want, w.whole(t, eastRegion), "the read is right with or without the aggregates")
		})
	}
}

// A day bucket is folded like an hour: the same aggregate as the packed read, one query after it.
func TestRollUp_DayBucket(t *testing.T) {
	t.Parallel()

	w := newWorld()
	want := w.seed(t, 20)
	day := hourOfStart().Truncate(24 * time.Hour)
	w.table.Advance(dynamoschema.FirstPassAt(day.Add(24*time.Hour)).Sub(w.table.Now()) + time.Minute)

	read := func() map[string]int64 {
		reader, err := dynamodbstore.New(
			w.table.Region(eastRegion),
			dynamodbstore.WithTable(globalTable),
			dynamodbstore.WithNow(w.table.Now),
		)
		require.NoError(t, err)

		series, err := reader.Counts(t.Context(), globalSet, store.Day, day, day.Add(24*time.Hour), nil)
		require.NoError(t, err)

		out := map[string]int64{}
		for _, one := range series {
			out[one.Key] = one.Buckets[0].Count
		}

		return out
	}

	assert.Equal(t, want, read())

	report, err := w.roller(t, w.table.Region(eastRegion)).RollUp(t.Context(), &store.RollUpOptions{
		From: day, Until: day.Add(24 * time.Hour), FlagSets: []string{globalSet}, Kinds: []store.Granularity{store.Day},
	})
	require.NoError(t, wrapped(err))
	assert.Equal(t, 1, report.BucketsFolded)
	assert.Equal(t, dynamoschema.Shards+1, report.ItemsWritten)

	w.pastMargin()

	before := w.table.Stats(eastRegion)

	assert.Equal(t, want, read())
	assert.Equal(t, 1, w.table.Stats(eastRegion).Queries-before.Queries, "one query of the aggregate partition")
}
