package dynamodbexporter_test

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// refusingKey fails every BatchGetItem that holds the key of one partition (alone or in a chunk), as a key that stays
// unprocessed does.
type refusingKey struct {
	*ddbglobal.Client

	partition string
}

// stale answers every eventually consistent marker read with "none", as a replica that has not seen the markers.
type stale struct {
	dynamodbexporter.Roller

	folded, skipped *atomic.Int64
}

// advancing moves the clock of the table by a minute at each fold, as a fold that takes a while does.
type advancing struct {
	dynamodbexporter.Roller

	table *ddbglobal.Table
}

func (c refusingKey) BatchGetItem(
	ctx context.Context, input *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	for _, request := range input.RequestItems {
		for _, key := range request.Keys {
			//nolint:errcheck // optional type assertion in test fake or helper
			partition, _ := key["pk"].(*types.AttributeValueMemberS)
			if partition != nil && partition.Value == c.partition {
				return nil, &smithy.GenericAPIError{Code: "ThrottlingException", Message: modelMessage}
			}
		}
	}

	out, err := c.Client.BatchGetItem(ctx, input, opts...)
	if err != nil {
		return nil, fmt.Errorf("batch get: %w", err)
	}

	return out, nil
}

// One marker that cannot be read does not stop the other buckets of the flag set from being folded.
func TestExporter_RollUpDuty_OneUnreadMarkerDoesNotBlockTheSet(t *testing.T) {
	t.Parallel()

	w := newWorld()
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	now := hourOfStart().Add(72 * time.Hour)
	oldest := now.Add(-40 * time.Hour).Truncate(time.Hour)

	r := w.relayOn(t, w.table.Region(eastRegion))
	r.exp.Roller = w.roller(t, refusingKey{
		Client: w.table.Region(eastRegion), partition: dynamoschema.AggHourPK(globalSet, oldest),
	})

	require.NoError(t, r.exp.Export(ctx, []exporter.ExportableEvent{w.record(flagA, 1)}))
	w.table.Advance(72 * time.Hour)
	r.roll(w.table.Now())

	stats := r.exp.Stats()
	assert.Positive(t, stats.RollUpPasses, "the buckets whose markers were read were folded")
	assert.Equal(t, 1, logs.FilterMessageSnippet("could not roll up").Len())

	newest := now.Add(-dynamoschema.FirstPassAge - time.Hour).Truncate(time.Hour)
	assert.True(t, markerAt(t, w.roller(t, w.table.Region(eastRegion)), store.Hour, newest).Found)
}

func (s stale) RollUp(
	ctx context.Context, opts *store.RollUpOptions,
) (store.RollUpReport, error) {
	report, err := s.Roller.RollUp(ctx, opts)
	if err != nil {
		return report, fmt.Errorf("roll up: %w", err)
	}

	if report.BucketsFolded == 0 {
		s.skipped.Add(1)
	} else {
		s.folded.Add(1)
	}

	return report, nil
}

func (stale) PeekMarkers(_ context.Context, refs []store.BucketRef) ([]store.Marker, error) {
	return make([]store.Marker, len(refs)), nil
}

// A bucket that the strong read inside the fold finds folded already is not counted as a fold.
func TestExporter_RollUpDuty_SkipIsNotAFold(t *testing.T) {
	t.Parallel()

	w := newWorld()
	first := w.relayOn(t, w.table.Region(eastRegion))
	first.exp.Roller = w.roller(t, w.table.Region(eastRegion))

	w.count(t, first, flagA, 1)
	w.table.Advance(72 * time.Hour)
	first.roll(w.table.Now())
	require.Positive(t, first.exp.Stats().RollUpPasses)

	second := w.relayOn(t, w.table.Region(westRegion))

	var folded, skipped atomic.Int64

	second.exp.Roller = stale{Roller: w.roller(t, w.table.Region(westRegion)), folded: &folded, skipped: &skipped}

	w.count(t, second, flagA, 1)
	w.table.Advance(dynamoschema.ClaimLife + time.Minute)
	w.converge()
	second.roll(w.table.Now())

	stats := second.exp.Stats()

	require.Positive(t, skipped.Load(), "the first relay folded some of the buckets before")
	assert.Equal(t, int(folded.Load()), stats.RollUpPasses, "only the folds are counted as folds")
	assert.GreaterOrEqual(t, stats.RollUpSkippedMarker, int(skipped.Load()))
}

func (a advancing) RollUp(
	ctx context.Context, opts *store.RollUpOptions,
) (store.RollUpReport, error) {
	a.table.Advance(time.Minute)

	report, err := a.Roller.RollUp(ctx, opts)
	if err != nil {
		return report, fmt.Errorf("roll up: %w", err)
	}

	return report, nil
}

// A lease runs from the moment of its claim, not from the start of the round.
func TestExporter_RollUpDuty_ClaimLeaseStartsAtTheClaim(t *testing.T) {
	t.Parallel()

	w := newWorld()
	r := w.relayOn(t, w.table.Region(eastRegion))
	r.exp.Roller = advancing{Roller: w.roller(t, w.table.Region(eastRegion)), table: w.table}

	w.count(t, r, flagA, 1)
	w.table.Advance(72 * time.Hour)

	start := w.table.Now()
	r.roll(start)

	folds := r.exp.Stats().RollUpPasses
	require.GreaterOrEqual(t, folds, 3)

	var latest int64

	for _, held := range w.table.Items(eastRegion) {
		//nolint:errcheck // optional type assertion in test fake or helper
		sortKey, _ := held["sk"].(*types.AttributeValueMemberS)
		//nolint:errcheck // optional type assertion in test fake or helper
		until, _ := held["until"].(*types.AttributeValueMemberN)

		if sortKey == nil || until == nil || sortKey.Value != dynamoschema.ClaimSK {
			continue
		}

		at, err := strconv.ParseInt(until.Value, 10, 64)
		require.NoError(t, err)

		latest = max(latest, at)
	}

	want := start.Add(time.Duration(folds-1)*time.Minute + dynamoschema.ClaimLife).Unix()
	assert.GreaterOrEqual(t, latest, want, "the last lease was taken after the earlier folds")
}

// A bucket that failed and whose claim is held by the failed attempt is skipped by the next round: that is no recovery.
func TestExporter_RollUpDuty_ClaimSkipIsNotARecovery(t *testing.T) {
	t.Parallel()

	w := newWorld()
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	now := hourOfStart().Add(72 * time.Hour)
	oldest := now.Add(-40 * time.Hour).Truncate(time.Hour)

	r := w.relayOn(t, w.table.Region(eastRegion))
	r.exp.Roller = w.roller(t, poisoning{Client: w.table.Region(eastRegion), codes: map[string]string{
		dynamoschema.AggHourPK(globalSet, oldest): accessDenied,
	}})

	require.NoError(t, r.exp.Export(ctx, []exporter.ExportableEvent{w.record(flagA, 1)}))
	w.table.Advance(72 * time.Hour)
	r.roll(w.table.Now())
	require.Equal(t, 1, logs.FilterMessageSnippet("could not roll up").Len())

	// the claim of the failed bucket is live: the next round skips it, and every other bucket is covered
	w.table.Advance(time.Minute)
	r.roll(w.table.Now())

	assert.Zero(
		t,
		logs.FilterMessageSnippet("closed buckets again").Len(),
		"the failed bucket was not tried: no recovery",
	)

	// its claim ends, the bucket fails again with the same class: no new warning either
	w.table.Advance(dynamoschema.ClaimLife + time.Minute)
	r.roll(w.table.Now())

	assert.Equal(t, 1, logs.FilterMessageSnippet("could not roll up").Len())
	assert.Zero(t, logs.FilterMessageSnippet("closed buckets again").Len())
}

// partItem is one part of a shard aggregate, as the fold writes it.
func partItem(
	shard string,
	part int,
	gen string,
	parts int64,
	counts map[string]int64,
	expire int64,
) map[string]types.AttributeValue {
	held := map[string]types.AttributeValue{}
	for flag, count := range counts {
		held[flag] = &types.AttributeValueMemberN{Value: strconv.FormatInt(count, 10)}
	}

	number := func(n int64) types.AttributeValue {
		return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
	}

	return map[string]types.AttributeValue{
		dynamoschema.AttrPK:     &types.AttributeValueMemberS{Value: dynamoschema.AggHourPK(globalSet, hourOfStart())},
		dynamoschema.AttrSK:     &types.AttributeValueMemberS{Value: dynamoschema.AggShardSK(shard, part)},
		dynamoschema.AttrCounts: &types.AttributeValueMemberM{Value: held},
		dynamoschema.AttrPass:   number(2),
		dynamoschema.AttrAt:     number(1),
		dynamoschema.AttrGen:    &types.AttributeValueMemberS{Value: gen},
		dynamoschema.AttrParts:  number(parts),
		dynamoschema.AttrExp:    number(expire),
	}
}

// A shard whose part count changed between two folds leaves a part of the older write behind (the replicas keep the
// item by item order): a reader uses exactly the parts 0..parts-1 of the first part's write and never counts the
// leftover,; the leftover expires with its own exp, like any item.
func TestRollUp_LeftoverPartIsIgnoredByReaders(t *testing.T) {
	t.Parallel()

	w := newWorld()
	w.table.Advance(firstPass())

	shard := dynamoschema.Shard("kept")
	expire := w.table.Now().Add(time.Hour).Unix()
	client := w.table.Region(eastRegion)

	put := func(items ...map[string]types.AttributeValue) {
		requests := make([]types.WriteRequest, len(items))
		for i, held := range items {
			requests[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: held}}
		}

		_, err := client.BatchWriteItem(t.Context(), &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{globalTable: requests},
		})
		require.NoError(t, err)
	}

	// the newer write has two parts; part 2 is what an older write of three parts left
	put(
		partItem(shard, 0, "new", 2, map[string]int64{"kept": 5}, expire),
		partItem(shard, 1, "new", 2, map[string]int64{"kept-too": 7}, expire),
		partItem(shard, 2, "old", 3, map[string]int64{"leftover": 100}, expire),
	)

	got := w.whole(t, eastRegion)
	assert.Equal(t, int64(5), got["kept"])
	assert.Equal(t, int64(7), got["kept-too"])
	assert.NotContains(t, got, "leftover", "a part past the count of the first part is not part of the answer")
}
