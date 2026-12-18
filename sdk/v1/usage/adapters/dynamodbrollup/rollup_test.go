package dynamodbrollup_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

const (
	rollTable = "roll_table"
	rollSet   = "prod"
	rollFlag  = "flag-a"
	rollRegn  = "r1"
	rollFlagB = "flag-b"
	rollLate  = "late"
	rollFlagC = "flag-c"
)

var errWrite = errors.New("write refused")
var errCancelCause = errors.New("shutting down")

func rollHour() time.Time { return time.Date(2099, 6, 15, 10, 0, 0, 0, time.UTC) }

func rollEnd() time.Time { return rollHour().Add(time.Hour) }

func nattr(n int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}

func sattr(s string) *types.AttributeValueMemberS { return &types.AttributeValueMemberS{Value: s} }

// rollWorld is a one-region table with a clock at the end of the hour of the tests.
type rollWorld struct {
	table  *ddbglobal.Table
	client *ddbglobal.Client
}

func newRollWorld() *rollWorld {
	table := ddbglobal.New(rollEnd(), rollRegn)

	return &rollWorld{table: table, client: table.Region(rollRegn)}
}

func (w *rollWorld) put(t *testing.T, items ...map[string]types.AttributeValue) {
	t.Helper()

	requests := make([]types.WriteRequest, len(items))
	for i, held := range items {
		requests[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: held}}
	}

	_, err := w.client.BatchWriteItem(t.Context(), &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]types.WriteRequest{rollTable: requests},
	})
	require.NoError(t, err)
}

// packed puts the totals of one writer in the hour or day of the tests.
func (w *rollWorld) packed(t *testing.T, res store.Granularity, writer string, totals map[string]int64) {
	t.Helper()

	byShard := map[string]map[string]types.AttributeValue{}

	for flag, total := range totals {
		shard := dynamoschema.Shard(flag)
		if byShard[shard] == nil {
			byShard[shard] = map[string]types.AttributeValue{}
		}

		byShard[shard][flag] = nattr(total)
	}

	for shard, counts := range byShard {
		partition := dynamoschema.HourPK(rollSet, rollHour(), shard)
		if res == store.Day {
			partition = dynamoschema.DayPK(rollSet, rollHour().Truncate(24*time.Hour), shard)
		}

		w.put(t, map[string]types.AttributeValue{
			dynamoschema.AttrPK: sattr(partition), dynamoschema.AttrSK: sattr(writer),
			dynamoschema.AttrCounts:  &types.AttributeValueMemberM{Value: counts},
			dynamoschema.AttrVersion: nattr(1), dynamoschema.AttrExp: nattr(rollEnd().Add(1000 * time.Hour).Unix()),
		})
	}
}

func (w *rollWorld) roller(t *testing.T, client dynamodbrollup.Client) *dynamodbrollup.Roller {
	t.Helper()

	roller, err := dynamodbrollup.New(
		client,
		dynamodbrollup.WithTable(rollTable),
		dynamodbrollup.WithNow(w.table.Now),
	)
	require.NoError(t, err)

	return roller
}

func (w *rollWorld) reader(t *testing.T) *dynamodbstore.Store {
	t.Helper()

	reader, err := dynamodbstore.New(w.client, dynamodbstore.WithTable(rollTable), dynamodbstore.WithNow(w.table.Now))
	require.NoError(t, err)

	return reader
}

func (w *rollWorld) counts(t *testing.T, keys ...string) map[string]int64 {
	t.Helper()

	series, err := w.reader(t).Counts(t.Context(), rollSet, store.Hour, rollHour(), rollEnd(), keys)
	require.NoError(t, err)

	out := map[string]int64{}
	for _, one := range series {
		out[one.Key] = one.Buckets[0].Count
	}

	return out
}

func (*rollWorld) window() *dynamodbrollup.RollUpOptions {
	return &dynamodbrollup.RollUpOptions{
		From: rollHour(), Until: rollEnd(), FlagSets: []string{rollSet}, Kinds: []store.Granularity{store.Hour},
	}
}

func (w *rollWorld) advanceTo(at time.Time) { w.table.Advance(at.Sub(w.table.Now())) }

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  dynamodbrollup.Client
		wantErr error
		name    string
		opts    []dynamodbrollup.Option
	}{
		{
			name:    "nil client",
			opts:    []dynamodbrollup.Option{dynamodbrollup.WithTable(rollTable)},
			wantErr: dynamodbrollup.ErrNilClient,
		},
		{name: "empty table name is the default", client: newRollWorld().client},
		{
			name: "invalid table name", client: newRollWorld().client,
			opts: []dynamodbrollup.Option{dynamodbrollup.WithTable("a/b")}, wantErr: dynamodbrollup.ErrInvalidTable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dynamodbrollup.New(tt.client, tt.opts...)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestRoller_RollUp_Options(t *testing.T) {
	t.Parallel()

	tests := []struct {
		opts    func(w *rollWorld) *dynamodbrollup.RollUpOptions
		wantErr error
		name    string
		want    dynamodbrollup.RollUpReport
	}{
		{
			name:    "no flag set",
			opts:    func(*rollWorld) *dynamodbrollup.RollUpOptions { return &dynamodbrollup.RollUpOptions{From: rollHour()} },
			wantErr: dynamodbrollup.ErrNoFlagSets,
		},
		{
			name: "no start",
			opts: func(*rollWorld) *dynamodbrollup.RollUpOptions {
				return &dynamodbrollup.RollUpOptions{FlagSets: []string{rollSet}}
			},
			wantErr: store.ErrInvalidPeriod,
		},
		{
			name: "a start after the end",
			opts: func(*rollWorld) *dynamodbrollup.RollUpOptions {
				return &dynamodbrollup.RollUpOptions{From: rollEnd(), Until: rollHour(), FlagSets: []string{rollSet}}
			},
			wantErr: store.ErrInvalidPeriod,
		},
		{
			name: "a kind that does not exist",
			opts: func(w *rollWorld) *dynamodbrollup.RollUpOptions {
				opts := w.window()
				opts.Kinds = []store.Granularity{store.Granularity(99)}

				return opts
			},
			wantErr: store.ErrInvalidGranularity,
		},
		{
			name: "a flag set that cannot be held is refused",
			opts: func(w *rollWorld) *dynamodbrollup.RollUpOptions {
				opts := w.window()
				opts.FlagSets = []string{"\xff"}

				return opts
			},
			wantErr: dynamodbrollup.ErrInvalidFlagSet,
		},
		{
			name: "one flag set that cannot be held among good ones refuses the call before anything is folded",
			opts: func(w *rollWorld) *dynamodbrollup.RollUpOptions {
				opts := w.window()
				opts.FlagSets = []string{rollSet, strings.Repeat("s", 1025)}

				return opts
			},
			wantErr: dynamodbrollup.ErrInvalidFlagSet,
		},
		{
			name: "a bad kind after a good one refuses the call before anything is folded",
			opts: func(w *rollWorld) *dynamodbrollup.RollUpOptions {
				opts := w.window()
				opts.Kinds = []store.Granularity{store.Hour, store.Granularity(99)}

				return opts
			},
			wantErr: store.ErrInvalidGranularity,
		},
		{
			name: "until now, both kinds: the hour is young, the day starts before From and is left out",
			opts: func(*rollWorld) *dynamodbrollup.RollUpOptions {
				return &dynamodbrollup.RollUpOptions{From: rollHour(), FlagSets: []string{rollSet}}
			},
			want: dynamodbrollup.RollUpReport{BucketsWaiting: 1},
		},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			w := newRollWorld()
			report, err := w.roller(t, w.client).RollUp(t.Context(), row.opts(w))

			if row.wantErr != nil {
				require.ErrorIs(t, err, row.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, row.want, report)
		})
	}
}

func TestRoller_Markers(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	roller := w.roller(t, w.client)

	_, err := roller.Markers(t.Context(), []dynamodbrollup.BucketRef{{FlagSet: rollSet, Kind: store.Granularity(7)}})
	require.ErrorIs(t, err, store.ErrInvalidGranularity)

	_, err = roller.Markers(t.Context(), []dynamodbrollup.BucketRef{{FlagSet: "\xff", Kind: store.Hour}})
	require.ErrorIs(t, err, store.ErrInvalidPeriod)

	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	_, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	got, err := roller.Markers(t.Context(), []dynamodbrollup.BucketRef{
		{FlagSet: rollSet, Kind: store.Hour, Start: rollHour().Add(-time.Hour)},
		{FlagSet: rollSet, Kind: store.Hour, Start: rollHour()},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.False(t, got[0].Found)
	assert.True(t, got[1].Found)
	assert.Equal(t, int64(dynamoschema.PassFirst), got[1].Pass)
	assert.False(t, got[1].Final)
	assert.False(t, got[1].Confirmed)
	assert.Equal(t, w.table.Now().Unix(), got[1].At.Unix())

	peeked, err := roller.PeekMarkers(t.Context(), []dynamodbrollup.BucketRef{
		{FlagSet: rollSet, Kind: store.Hour, Start: rollHour()},
	})
	require.NoError(t, err)
	assert.Equal(t, got[1], peeked[0], "the eventually consistent read finds the same marker")
}

// The passes of one bucket, as the marker and the reads show them.
func TestRoller_RollUp_Passes(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	roller := w.roller(t, w.client)
	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3, rollFlagB: 1})
	w.packed(t, store.Hour, "w2", map[string]int64{rollFlag: 4})

	// a count of an earlier version, shared by the writers
	w.put(t, map[string]types.AttributeValue{
		dynamoschema.AttrPK: sattr(dynamoschema.LegacyHourPK(rollSet, rollHour())), dynamoschema.AttrSK: sattr("old"),
		dynamoschema.AttrN: nattr(5), dynamoschema.AttrExp: nattr(rollEnd().Add(1000 * time.Hour).Unix()),
	})

	want := map[string]int64{rollFlag: 7, rollFlagB: 1, "old": 5}

	report, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsWaiting, "too young for a first pass")
	assert.Equal(t, want, w.counts(t), "read from the packed items")

	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	report, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFolded)
	assert.Equal(t, dynamoschema.Shards+1, report.ItemsWritten, "an item for each shard, and the marker")
	assert.Zero(t, report.BucketsFinal)

	assert.Equal(t, want, w.counts(t), "the aggregates, at once: the marker has no age test")

	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)

	before := w.table.Stats(rollRegn)
	assert.Equal(t, want, w.counts(t), "aggregates")
	assert.Equal(t, 1, w.table.Stats(rollRegn).Queries-before.Queries, "one query")

	report, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)
	assert.Equal(t, dynamodbrollup.RollUpReport{BucketsDone: 1, Reads: 1}, report, "the marker covers the pass")

	// a late record: it waits for the next pass, whether its flag was in the fold or not (documented)
	w.packed(t, store.Hour, "w3", map[string]int64{rollFlag: 2, rollLate: 9})

	assert.Equal(t, int64(7), w.counts(t, rollFlag)[rollFlag], "stale until the next pass")
	assert.Equal(t, int64(0), w.counts(t, rollLate)[rollLate], "its shard item does not list it yet")
	assert.Equal(t, int64(0), w.counts(t, "never")["never"])

	w.advanceTo(dynamoschema.SecondPassAt(rollEnd()).Add(time.Minute))

	report, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)
	assert.Equal(
		t, len(map[string]bool{dynamoschema.Shard(rollFlag): true, dynamoschema.Shard(rollLate): true})+1,
		report.ItemsWritten, "the changed shard items, the marker",
	)

	w.advanceTo(dynamoschema.FinalPassAt(rollEnd()).Add(time.Minute))

	report, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFinal)

	w.advanceTo(dynamoschema.ConfirmPassAt(rollEnd()).Add(time.Minute))

	report, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFolded)

	marker := markerOf(t, roller)
	assert.True(t, marker.Final)
	assert.True(t, marker.Confirmed)
	assert.Equal(t, int64(dynamoschema.PassConfirm), marker.Pass)

	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)

	assert.Equal(t, int64(9), w.counts(t, rollLate)[rollLate])
	assert.Equal(t, int64(9), w.counts(t)[rollLate])

	forced := w.window()
	forced.Force = true

	report, err = roller.RollUp(t.Context(), forced)
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFolded, "forced: the confirmed bucket is folded again")
}

func TestRoller_RollUp_Day(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	day := rollHour().Truncate(24 * time.Hour)

	w.packed(t, store.Day, "w1", map[string]int64{rollFlag: 6})
	w.advanceTo(dynamoschema.FirstPassAt(day.Add(24 * time.Hour)).Add(time.Minute))

	report, err := w.roller(t, w.client).RollUp(t.Context(), &dynamodbrollup.RollUpOptions{
		From: day, Until: day.Add(24 * time.Hour), FlagSets: []string{rollSet}, Kinds: []store.Granularity{store.Day},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFolded)

	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)

	series, err := w.reader(t).Counts(t.Context(), rollSet, store.Day, day, day.Add(24*time.Hour), []string{rollFlag})
	require.NoError(t, err)
	assert.Equal(t, int64(6), series[0].Buckets[0].Count)
}

// batchFault replaces the BatchWriteItem of the client.
type batchFault struct {
	*ddbglobal.Client

	answer func(*dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error)
}

func (f batchFault) BatchWriteItem(
	_ context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	return f.answer(in)
}

func TestRoller_RollUp_WriteFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		answer  func(*dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error)
		wantErr error
		name    string
	}{
		{
			name:    "a refused write",
			answer:  func(*dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) { return nil, errWrite },
			wantErr: store.ErrUnavailable,
		},
		{
			name: "items that stay unprocessed",
			answer: func(in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
				return &dynamodb.BatchWriteItemOutput{UnprocessedItems: in.RequestItems}, nil
			},
			wantErr: store.ErrUnavailable,
		},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			w := newRollWorld()
			w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
			w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

			_, err := w.roller(t, batchFault{Client: w.client, answer: row.answer}).RollUp(t.Context(), w.window())
			require.ErrorIs(t, err, row.wantErr)

			marker := markerOf(t, w.roller(t, w.client))
			assert.False(t, marker.Found, "no marker: the bucket is read from the packed items")
			assert.Equal(t, map[string]int64{rollFlag: 3}, w.counts(t))
		})
	}
}

// A context cancelled with a cause of its own, during the wait between the repeats of a write, still gives
// [context.Canceled].
func TestRoller_RollUp_CancelCauseDuringRepeatWait(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)

	w := newRollWorld()
	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	answer := func(in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
		cancel(errCancelCause)

		return &dynamodb.BatchWriteItemOutput{UnprocessedItems: in.RequestItems}, nil
	}

	_, err := w.roller(t, batchFault{Client: w.client, answer: answer}).RollUp(ctx, w.window())
	require.ErrorIs(t, err, context.Canceled)
}

// markerOf is the marker of the bucket of the rows.
func markerOf(t *testing.T, roller *dynamodbrollup.Roller) dynamodbrollup.Marker {
	t.Helper()

	got, err := roller.Markers(t.Context(), []dynamodbrollup.BucketRef{
		{FlagSet: rollSet, Kind: store.Hour, Start: rollHour()},
	})
	require.NoError(t, err)
	require.Len(t, got, 1)

	return got[0]
}
