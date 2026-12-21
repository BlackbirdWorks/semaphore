package dynamodbexporter_test

import (
	"context"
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
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

// flagA is the flag of most rows below; accessDenied the code of a refused permission.
const (
	flagA        = "flag-a"
	accessDenied = "AccessDeniedException"
	// modelMessage is the text of the errors that the tests make the model answer.
	modelMessage = "ddbglobal"
	flagB        = "flag-b"
)

// failingWrites refuses the writes of the shard aggregate of one flag.
type failingWrites struct {
	*ddbglobal.Client

	flag string
	fail atomic.Bool
}

// firstPass is the time of the tests when the hour of the start is due for its first roll-up pass (it ended at 11h):
// 12h20 and a little more.
func firstPass() time.Duration {
	return dynamoschema.FirstPassAt(hourOfStart().Add(time.Hour)).Sub(start()) + time.Minute
}

func (w *world) roller(t *testing.T, client dynamodbrollup.Client) *dynamodbrollup.Roller {
	t.Helper()

	roller, err := dynamodbrollup.New(
		client,
		dynamodbrollup.WithTable(globalTable),
		dynamodbrollup.WithNow(w.table.Now),
	)
	require.NoError(t, err)

	return roller
}

func (w *world) rollUp(t *testing.T, client dynamodbrollup.Client) (store.RollUpReport, error) {
	t.Helper()

	report, err := w.roller(t, client).RollUp(t.Context(), &store.RollUpOptions{
		From: hourOfStart(), Until: hourOfStart().Add(time.Hour), FlagSets: []string{globalSet},
		Kinds: []store.Granularity{store.Hour},
	})

	return report, wrapped(err)
}

func (w *world) whole(t *testing.T, region string) map[string]int64 {
	t.Helper()

	reader, err := dynamodbstore.New(
		w.table.Region(region),
		dynamodbstore.WithTable(globalTable),
		dynamodbstore.WithNow(w.table.Now),
	)
	require.NoError(t, err)

	series, err := reader.Counts(t.Context(), globalSet, store.Hour, hourOfStart(), hourOfStart().Add(time.Hour), nil)
	require.NoError(t, err)

	out := map[string]int64{}
	for _, one := range series {
		out[one.Key] = one.Buckets[0].Count
	}

	return out
}

// seed makes the hour of the start with count flags written by an exporter in each region: the flag i has the total
// i+1 from the east and 2 from the west.
func (w *world) seed(t *testing.T, flags int) map[string]int64 {
	t.Helper()

	east := w.writer(t, w.table.Region(eastRegion))
	west := w.writer(t, w.table.Region(westRegion))
	want := map[string]int64{}

	for i := range flags {
		flag := "flag-" + strconv.Itoa(i)

		w.flush(t, east, flag, int64(i+1))
		w.flush(t, west, flag, 2)

		want[flag] = int64(i + 3)
	}

	// the background retry of an exporter is on a real timer and would seal the closed hour while a test counts calls
	require.NoError(t, east.Close())
	require.NoError(t, west.Close())
	w.converge()

	return want
}

// The fold of a converged bucket equals the packed read, for the whole set and for each flag; the reads after it are
// one request, and the reads before it are the 258 of the packed layout (the aggregate partition has no marker yet).
func TestRollUp_EqualsPackedRead(t *testing.T) {
	t.Parallel()

	w := newWorld()
	want := w.seed(t, 100)
	w.table.Advance(firstPass())

	before := w.table.Stats(eastRegion)
	assert.Equal(t, want, w.whole(t, eastRegion), "before the fold")

	cost := w.table.Stats(eastRegion)
	assert.Equal(
		t,
		1+1+dynamoschema.Shards,
		cost.Queries-before.Queries,
		"the partition with no marker, the legacy one, 256 shards",
	)

	report, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	assert.Equal(t, dynamoschema.Shards, report.ShardsFolded, "an item for each shard, empty ones too")
	assert.Zero(t, report.ShardsSkipped)
	assert.Equal(t, dynamoschema.Shards+1, report.ItemsWritten, "the shard items and the marker")
	assert.Equal(t, 1, report.BucketsFolded)
	assert.Zero(t, report.BucketsFinal)

	w.converge()
	w.pastMargin()

	before = w.table.Stats(westRegion)
	assert.Equal(t, want, w.whole(t, westRegion), "after the fold")

	cost = w.table.Stats(westRegion)
	assert.Equal(t, 1, cost.Queries-before.Queries, "one query of the aggregate partition")
	assert.Zero(t, cost.Batches-before.Batches)
	assert.Equal(t, dynamoschema.Shards+1, cost.Items-before.Items, "the shard items and the marker")

	before = w.table.Stats(westRegion)
	assert.Equal(t, int64(10+3), w.read(t, westRegion, "flag-10"))

	cost = w.table.Stats(westRegion)
	assert.Equal(t, 1, cost.Batches-before.Batches, "the named read: the shard item in one request")
	assert.Equal(t, 1, cost.Queries-before.Queries, "the whole-set read is one query")
}

// Running the fold again changes nothing: every shard is skipped and nothing is written.
func TestRollUp_TwiceIsTheSame(t *testing.T) {
	t.Parallel()

	w := newWorld()
	want := w.seed(t, 60)
	w.table.Advance(firstPass())

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	items := len(w.table.Items(eastRegion))
	stats := w.table.Stats(eastRegion)

	report, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	assert.Equal(t, store.RollUpReport{BucketsDone: 1, Reads: 1}, report, "the marker covers the pass")
	assert.Len(t, w.table.Items(eastRegion), items)
	assert.Equal(t, stats.Writes, w.table.Stats(eastRegion).Writes, "no write at all")

	forced, err := w.roller(t, w.table.Region(eastRegion)).RollUp(t.Context(), &store.RollUpOptions{
		From: hourOfStart(), Until: hourOfStart().Add(time.Hour), FlagSets: []string{globalSet},
		Kinds: []store.Granularity{store.Hour}, Force: true,
	})
	require.NoError(t, err)
	assert.Equal(t, dynamoschema.Shards, forced.ShardsSkipped, "forced: every shard is read, none differs")
	assert.Equal(t, 1, forced.ItemsWritten, "only the marker")
	assert.Equal(t, 1, forced.BucketsFolded)
	assert.Equal(t, want, w.whole(t, eastRegion))
}

// Two regions fold at once, each with its own view of the packed items (the replication has not arrived). Each reader
// sees its own region's fold until the table converges; one more pass in a region that now sees everything puts the
// aggregate right.
func TestRollUp_TwoRegionsDifferentViews(t *testing.T) {
	t.Parallel()

	w := newWorld()
	w.table.SetLag(10 * time.Hour)

	east := w.writer(t, w.table.Region(eastRegion))
	west := w.writer(t, w.table.Region(westRegion))

	w.flush(t, east, flagA, 10)
	w.flush(t, west, flagA, 5)
	w.table.Advance(firstPass())

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	_, err = w.rollUp(t, w.table.Region(westRegion))
	require.NoError(t, err)

	assert.Equal(t, int64(10), w.read(t, eastRegion, flagA), "east sees its own fold and its own item")
	assert.Equal(t, int64(5), w.read(t, westRegion, flagA), "west sees its own fold and its own item")

	w.table.Settle()
	w.table.Advance(dynamoschema.SecondPassAt(hourEnd()).Sub(w.table.Now()) + time.Minute)

	report, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)
	assert.Equal(t, 1, report.ShardsFolded, "the second pass sees everything and puts the aggregate right")

	w.converge()
	w.table.Settle()
	w.pastMargin()
	w.both(t, flagA, 15)
	assert.Equal(t, map[string]int64{flagA: 15}, w.whole(t, westRegion))
}

// A write that arrives after the first pass (a relay that could not write before) is picked up by the next pass, and
// only the shard it is in is written again.
func TestRollUp_LateWriteRewritesOneShard(t *testing.T) {
	t.Parallel()

	w := newWorld()
	want := w.seed(t, 100)
	w.table.Advance(firstPass())

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	late := w.writer(t, w.table.Region(westRegion))
	require.NoError(
		t,
		late.Export(t.Context(), exportable(usageEvent(globalSet, "flag-7", 100, hourOfStart().Add(time.Minute)))),
	)
	w.converge()
	w.table.Advance(dynamoschema.SecondPassAt(hourEnd()).Sub(w.table.Now()) + time.Minute)

	report, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	want["flag-7"] += 100

	assert.Equal(t, 1, report.ShardsFolded)
	assert.Equal(
		t,
		2,
		report.ItemsWritten,
		"the one flag that changed, the marker",
	)

	w.pastMargin()
	assert.Equal(t, want, w.whole(t, eastRegion))
}

// The shared items of earlier versions are in the aggregate.
func TestRollUp_LegacyItemsAreFolded(t *testing.T) {
	t.Parallel()

	w := newWorld()
	east := w.writer(t, w.table.Region(eastRegion))
	w.flush(t, east, "mixed", 3)
	require.NoError(t, oldShape(w.table.Region(eastRegion), "mixed", 7))
	require.NoError(t, oldShape(w.table.Region(eastRegion), "only-old", 4))
	w.converge()
	w.table.Advance(firstPass())

	want := map[string]int64{"mixed": 10, "only-old": 4}
	assert.Equal(t, want, w.whole(t, eastRegion))

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	assert.Equal(t, want, w.whole(t, eastRegion))
	assert.Equal(t, int64(10), w.read(t, eastRegion, "mixed"))
}

func (f *failingWrites) BatchWriteItem(
	ctx context.Context, input *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	for _, requests := range input.RequestItems {
		for _, request := range requests {
			//nolint:errcheck // optional type assertion in test fake or helper
			sortKey, _ := request.PutRequest.Item["sk"].(*types.AttributeValueMemberS)
			if f.fail.Load() && sortKey != nil &&
				sortKey.Value == dynamoschema.AggShardSK(dynamoschema.Shard(f.flag), 0) {
				return nil, &smithy.GenericAPIError{Code: "InternalServerError", Message: modelMessage}
			}
		}
	}

	out, err := f.Client.BatchWriteItem(ctx, input, opts...)
	if err != nil {
		return nil, wrapped(err)
	}

	return out, nil
}

// A shard that fails leaves no marker, the read stays on the packed items, and the next pass finishes the bucket.
func TestRollUp_FailedShardLeavesNoMarker(t *testing.T) {
	t.Parallel()

	w := newWorld()
	want := w.seed(t, 100)
	w.table.Advance(firstPass())

	broken := &failingWrites{Client: w.table.Region(eastRegion), flag: "flag-3"}
	broken.fail.Store(true)

	_, err := w.rollUp(t, broken)
	require.Error(t, err)

	marker := func() int {
		count := 0

		for _, held := range w.table.Items(eastRegion) {
			//nolint:errcheck // optional type assertion in test fake or helper
			if sortKey, _ := held["sk"].(*types.AttributeValueMemberS); sortKey != nil &&
				sortKey.Value == dynamoschema.MarkerSK {
				count++
			}
		}

		return count
	}

	assert.Zero(t, marker(), "no marker while a shard failed")
	assert.Equal(t, want, w.whole(t, eastRegion), "the read falls back to the packed items")

	broken.fail.Store(false)

	report, err := w.rollUp(t, broken)
	require.NoError(t, err)

	assert.Equal(t, 1, marker())
	assert.Equal(t, 1, report.BucketsFolded)
	assert.Equal(t, want, w.whole(t, eastRegion))
}

// A bucket that is too young is never read from aggregates, even when something that looks like one is there.
func TestRollUp_YoungBucketIsReadPacked(t *testing.T) {
	t.Parallel()

	w := newWorld()
	east := w.writer(t, w.table.Region(eastRegion))
	w.flush(t, east, flagA, 4)
	w.table.Advance(2 * time.Hour)

	report, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)
	assert.Equal(t, store.RollUpReport{BucketsWaiting: 1}, report, "the first pass is not due, no call")

	partition := dynamoschema.AggHourPK(globalSet, hourOfStart())
	put := func(sortKey string, attrs map[string]types.AttributeValue) {
		attrs["pk"] = &types.AttributeValueMemberS{Value: partition}
		attrs["sk"] = &types.AttributeValueMemberS{Value: sortKey}
		_, errPut := w.table.Region(eastRegion).BatchWriteItem(t.Context(), &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{globalTable: {{PutRequest: &types.PutRequest{Item: attrs}}}},
		})
		require.NoError(t, errPut)
	}

	put(dynamoschema.MarkerSK, map[string]types.AttributeValue{})
	put(dynamoschema.AggShardSK(dynamoschema.Shard(flagA), 0), map[string]types.AttributeValue{
		"c": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			flagA: &types.AttributeValueMemberN{Value: "999"},
		}},
		"parts": &types.AttributeValueMemberN{Value: "1"},
	})

	assert.Equal(
		t,
		int64(4),
		w.read(t, eastRegion, flagA),
		"the packed items, 11h20 is before the first pass (12h20)",
	)

	w.table.Advance(time.Hour)
	assert.Equal(t, int64(999), w.read(t, eastRegion, flagA), "past the first pass the shard item is believed")
}

// A flag key never makes a key of the aggregate partition (the shard items are keyed by shard), whatever it looks like.
func TestRollUp_FlagKeysThatLookLikeKeysKeepTheirTotals(t *testing.T) {
	t.Parallel()

	flags := []string{"!", "f", "f!", "\x00", "~", "a", "f#", "!c", "0a", "0a#1"}

	w := newWorld()
	east := w.writer(t, w.table.Region(eastRegion))
	want := map[string]int64{}

	for i, flag := range flags {
		w.flush(t, east, flag, int64(i+1))

		want[flag] = int64(i + 1)
	}

	w.table.Advance(firstPass())

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	assert.Equal(t, want, w.whole(t, eastRegion))
}

// A record for a bucket that ended more than the age cap ago is dropped and counted: the roll-up's final pass may have
// run, so nothing is written for it.
func TestExporter_RecordPastTheAgeCapIsDropped(t *testing.T) {
	t.Parallel()

	w := newWorld()
	exp := w.writer(t, w.table.Region(eastRegion))

	w.table.Advance(dynamoschema.MaxDirtyAge + 2*time.Hour)

	before := len(w.table.Items(eastRegion))

	require.NoError(
		t,
		exp.Export(t.Context(), exportable(usageEvent(globalSet, "f1", 3, hourOfStart().Add(time.Minute)))),
	)

	assert.Equal(t, 1, exp.Stats().TooLate, "the hour ended 26 hours ago; the day ended 12 hours ago")
	assert.Len(t, w.table.Items(eastRegion), before+2, "the day item and the last use, no hour item")
	assert.Equal(t, int64(0), w.read(t, eastRegion, "f1"))
}

// The final pass puts right what a pass of two regions left, and a bucket that is final costs one read.
func TestRollUp_FinalPass(t *testing.T) {
	t.Parallel()

	w := newWorld()
	want := w.seed(t, 30)
	w.table.Advance(firstPass())

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	w.table.Advance(dynamoschema.FinalPassAt(hourOfStart().Add(time.Hour)).Sub(w.table.Now()) + time.Minute)

	report, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFinal)
	assert.Zero(t, report.ItemsWritten-1, "nothing but the marker differs")

	report, err = w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)
	assert.Equal(t, store.RollUpReport{BucketsDone: 1, Reads: 1}, report)

	w.table.Advance(dynamoschema.ConfirmDelay)

	report, err = w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFolded, "the confirm pass runs although the marker says final")
	assert.Zero(t, report.ItemsWritten-1, "nothing but the marker differs")

	report, err = w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)
	assert.Equal(t, store.RollUpReport{BucketsDone: 1, Reads: 1}, report, "only confirmed stops the passes")

	w.pastMargin()
	assert.Equal(t, want, w.whole(t, eastRegion))
}

// The cost of a bucket of 10,000 flags written by 50 relays: the fold, and a read before and after it.
func TestRollUp_Cost(t *testing.T) {
	t.Parallel()

	// The figures of the documentation are 10,000 flags written by 50 relays. Every job of CI runs with the race
	// detector (no job runs the bench tag with tests), so CI runs the same code path at a tenth of that size. The full
	// size runs without the detector and takes a few seconds: the figures of the documentation come from this local
	// run: go test -count=1 -run TestRollUp_Cost -v ./exporter/dynamodbexporter
	flags, writers, batch := 10000, 50, 2500
	if raceBuild {
		flags, writers, batch = 1000, 10, 500
	}

	w := newWorld()
	w.table.SetLag(0)

	events := make([]*exporter.UsageEvent, 0, flags)
	for i := range flags {
		events = append(events, usageEvent(globalSet, "flag-"+strconv.Itoa(i), 1, start()))
	}

	for range writers {
		exp := w.writer(t, w.table.Region(eastRegion))

		for from := 0; from < len(events); from += batch {
			require.NoError(t, exp.Export(t.Context(), exportable(events[from:min(from+batch, len(events))]...)))
		}

		require.NoError(t, exp.Close(), "no background pass writes while the fold is counted")
	}

	w.table.Advance(firstPass())

	delta := func(run func()) ddbglobal.Stats {
		before := w.table.Stats(eastRegion)

		run()

		after := w.table.Stats(eastRegion)

		return ddbglobal.Stats{
			Writes: after.Writes - before.Writes, WriteUnits: after.WriteUnits - before.WriteUnits,
			Queries: after.Queries - before.Queries, Batches: after.Batches - before.Batches,
			Items: after.Items - before.Items, Bytes: after.Bytes - before.Bytes,
			ReadUnits: after.ReadUnits - before.ReadUnits, BatchWrites: after.BatchWrites - before.BatchWrites,
		}
	}

	oneFlag := func() {
		reader, err := dynamodbstore.New(
			w.table.Region(eastRegion),
			dynamodbstore.WithTable(globalTable),
			dynamodbstore.WithNow(w.table.Now),
		)
		require.NoError(t, err)

		got, err := reader.Counts(
			t.Context(), globalSet, store.Hour, hourOfStart(), hourOfStart().Add(time.Hour), []string{"flag-77"},
		)
		require.NoError(t, err)
		assert.Equal(t, int64(writers), got[0].Buckets[0].Count)
	}
	wholeSet := func() { assert.Len(t, w.whole(t, eastRegion), flags) }

	beforeOne, beforeWhole := delta(oneFlag), delta(wholeSet)

	var report store.RollUpReport

	fold := delta(func() {
		var err error

		report, err = w.rollUp(t, w.table.Region(eastRegion))
		require.NoError(t, err)
	})

	w.pastMargin()

	afterOne, afterWhole := delta(oneFlag), delta(wholeSet)

	t.Logf("fold: %+v report %+v", fold, report)
	t.Logf("one flag before %+v after %+v", beforeOne, afterOne)
	t.Logf("whole set before %+v after %+v", beforeWhole, afterWhole)

	assert.Equal(t, dynamoschema.Shards+1, report.ItemsWritten, "the shard items and the marker")
	assert.Equal(t, report.ItemsWritten, fold.Writes)
	assert.Equal(t, report.Writes, fold.BatchWrites)
	assert.Equal(t, 1+1+dynamoschema.Shards+1, report.Reads, "marker, stored aggregates, legacy, 256 shards")
	assert.Less(t, afterWhole.Queries, 12)

	// the figures of the table of the documentation (docs/userguide/integrations/exporters/dynamodb.md) that do not depend
	// on the size of the bucket: asserted in every build, so that a drift of the documented numbers fails CI, which runs
	// with the race detector only
	assert.Equal(t, 11, fold.BatchWrites, "fold: BatchWriteItem calls (257 items in chunks of 25)")
	assert.Equal(t, 258, fold.Queries, "fold: queries (stored aggregates, legacy, 256 shards)")
	assert.Equal(t, 257, fold.WriteUnits, "fold: write units (an item of about 600 bytes is one)")
	assert.Equal(t, 258, beforeWhole.Queries, "whole set before: queries")
	assert.Equal(t, 1, afterWhole.Queries, "whole set after: queries")
	assert.Equal(t, 257, afterWhole.Items, "whole set after: items")

	if !raceBuild {
		// the figures that depend on the size of the items: only the full size has them
		assert.Equal(t, 12800, fold.Items, "fold: items read")
		assert.InDelta(t, 1946, fold.ReadUnits, 0.5, "fold: read units")
		assert.InDelta(t, 1946, beforeWhole.ReadUnits, 0.5, "whole set before: read units")
		assert.InDelta(t, 40, afterWhole.ReadUnits, 0.5, "whole set after: read units")
		assert.InDelta(t, 9, beforeOne.ReadUnits, 0.5, "one flag before: read units")
		assert.InDelta(t, 1, afterOne.ReadUnits, 0.5, "one flag after: read units")
	}

	assert.Equal(t, 1, afterOne.Batches, "the one shard item in one request")
	assert.Zero(t, afterOne.Queries)
	assert.Less(t, afterWhole.ReadUnits, beforeWhole.ReadUnits)
}

func exportable(records ...*exporter.UsageEvent) []exporter.ExportableEvent {
	events := make([]exporter.ExportableEvent, len(records))
	for i, record := range records {
		events[i] = record
	}

	return events
}
