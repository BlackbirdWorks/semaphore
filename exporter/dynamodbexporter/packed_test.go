package dynamodbexporter_test

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// maxStoredItem is the size limit of an item of DynamoDB.
const maxStoredItem = 400 * 1024

// inShard returns n flag keys of the given length that all hash to the one shard.
func inShard(n, length int) []string {
	flags := make([]string, 0, n)
	want := ""

	for i := 0; len(flags) < n; i++ {
		name := fmt.Sprintf("%0*d", length, i)
		if want == "" {
			want = dynamoschema.Shard(name)
		}

		if dynamoschema.Shard(name) == want {
			flags = append(flags, name)
		}
	}

	return flags
}

// packedItems are the stored counter items of the hours, in a region.
func (w *world) packedItems(region string) []map[string]types.AttributeValue {
	var out []map[string]types.AttributeValue

	for _, held := range w.table.Items(region) {
		if strings.HasPrefix(attr(held["pk"]), "u3#h#") {
			out = append(out, held)
		}
	}

	return out
}

// sizeOfItem is the size of an item as DynamoDB counts it, for the attributes of a counter item.
func sizeOfItem(held map[string]types.AttributeValue) int {
	size := 0

	for name, value := range held {
		size += len(name)

		if packed, ok := value.(*types.AttributeValueMemberM); ok {
			for flag, count := range packed.Value {
				size += len(flag) + len(attr(count))
			}

			continue
		}

		size += len(attr(value))
	}

	return size
}

// Two flags of one shard share the item of a writer: a write of the item carries the whole map, so the flag that was
// not counted in a flush keeps its total.
func TestGlobalTable_TwoFlagsOfOneShardInDifferentFlushes(t *testing.T) {
	t.Parallel()

	w := newWorld()
	exp := w.writer(t, w.table.Region(eastRegion))
	flags := inShard(2, 12)

	w.flush(t, exp, flags[0], 5)
	w.table.Advance(time.Second)
	w.flush(t, exp, flags[1], 3)
	w.table.Advance(time.Second)
	w.flush(t, exp, flags[0], 2)
	w.converge()

	assert.Len(t, w.packedItems(eastRegion), 1, "one item for the hour of both flags")

	for _, region := range []string{eastRegion, westRegion} {
		assert.Equal(t, int64(7), w.read(t, region, flags[0]), region)
		assert.Equal(t, int64(3), w.read(t, region, flags[1]), region)
	}
}

// Many flags of one shard with long names do not fit one item: the later ones go to further items of the same writer,
// no item passes the limit of DynamoDB, a flag is in one item, and the sum is exact.
func TestGlobalTable_PartsWhenTheShardIsLarge(t *testing.T) {
	t.Parallel()

	const (
		count  = 5000
		length = 200
	)

	w := newWorld()
	exp := w.writer(t, w.table.Region(eastRegion))
	flags := inShard(count, length)
	records := make([]exporter.ExportableEvent, len(flags))

	for i, flag := range flags {
		records[i] = usageEvent(globalSet, flag, int64(i+1), w.table.Now())
	}

	require.NoError(t, exp.Export(t.Context(), records))

	// a second flush adds to every flag: the parts keep their flags
	for i := range records {
		records[i] = usageEvent(globalSet, flags[i], 1, w.table.Now())
	}

	w.table.Advance(time.Second)
	require.NoError(t, exp.Export(t.Context(), records))
	w.converge()

	items := w.packedItems(eastRegion)
	assert.GreaterOrEqual(t, len(items), 3, "5,000 flags of 200 bytes are about 1 MB")

	seen := map[string]int{}

	for _, held := range items {
		assert.Less(t, sizeOfItem(held), maxStoredItem)

		totals, ok := held["c"].(*types.AttributeValueMemberM)
		require.True(t, ok)

		for flag := range totals.Value {
			seen[flag]++
		}
	}

	require.Len(t, seen, count)

	for flag, parts := range seen {
		assert.Equal(t, 1, parts, "a flag is in one part: %s", flag[:8])
	}

	reader, err := dynamodbstore.New(
		w.table.Region(westRegion),
		dynamodbstore.WithTable(globalTable),
		dynamodbstore.WithNow(w.table.Now),
	)
	require.NoError(t, err)

	got, err := reader.Counts(t.Context(), globalSet, store.Hour, hourOfStart(), hourOfStart().Add(time.Hour), flags)
	require.NoError(t, err)
	require.Len(t, got, count)

	for i, series := range got {
		assert.Equal(t, int64(i+2), series.Buckets[0].Count, series.Key[:8])
	}
}

// The whole flag set (the 256 shard partitions) equals the reads of the flags one by one, with several writers.
func TestGlobalTable_WholeSetEqualsFlags(t *testing.T) {
	t.Parallel()

	w := newWorld()
	first := w.writer(t, w.table.Region(eastRegion))
	second := w.writer(t, w.table.Region(westRegion))

	want := map[string]int64{}

	for i := range 100 {
		flag := "flag-" + strconv.Itoa(i)

		w.flush(t, first, flag, int64(i+1))
		w.flush(t, second, flag, 2)

		want[flag] = int64(i + 3)
	}

	w.converge()

	reader, err := dynamodbstore.New(
		w.table.Region(eastRegion),
		dynamodbstore.WithTable(globalTable),
		dynamodbstore.WithNow(w.table.Now),
	)
	require.NoError(t, err)

	whole, err := reader.Counts(t.Context(), globalSet, store.Hour, hourOfStart(), hourOfStart().Add(time.Hour), nil)
	require.NoError(t, err)

	got := map[string]int64{}
	for _, series := range whole {
		got[series.Key] = series.Buckets[0].Count
	}

	assert.Equal(t, want, got)

	for flag, count := range want {
		assert.Equal(t, count, w.read(t, westRegion, flag), flag)
	}
}

// A relay with no new records still retries what failed, and makes the seals that are due: the background pass runs on
// each tick (the second tick is taken only after the pass of the first ended).
func TestExporter_BackgroundRetry(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	ticks := make(chan time.Time)
	exp := w.writer(t, bad)
	exp.Ticks = ticks

	bad.set("", outageNotApplied)
	export(t, exp, w.record("f1", 5))
	assert.Equal(t, 2, exp.Stats().Dirty, "the hour and the day")

	// nothing new comes: the store is back and the pass of the tick writes the counts
	bad.set("", outageNone)

	ticks <- w.table.Now()

	ticks <- w.table.Now()

	assert.Zero(t, exp.Stats().Dirty)

	w.converge()
	w.both(t, "f1", 5)

	// a pass with nothing to write makes no call
	writes := w.table.Stats(eastRegion).Writes

	ticks <- w.table.Now()

	ticks <- w.table.Now()

	assert.Equal(t, writes, w.table.Stats(eastRegion).Writes)

	// the hour is over by more than the lateness: the pass seals it and forgets it
	w.table.Advance(2 * time.Hour)

	ticks <- w.table.Now()

	ticks <- w.table.Now()

	assert.Equal(t, writes+1, w.table.Stats(eastRegion).Writes, "the seal of the hour")
	assert.Equal(t, 1, exp.Stats().Tracked, "the day is held")
}

// Close ends the background retry, and the exporter can be used again after it.
func TestExporter_BackgroundRetry_Close(t *testing.T) {
	t.Parallel()

	w := newWorld()
	ticks := make(chan time.Time)
	exp := w.writer(t, w.table.Region(eastRegion))
	exp.Ticks = ticks

	export(t, exp, w.record("f1", 1))
	require.NoError(t, exp.Close())

	select {
	case ticks <- w.table.Now():
		assert.Fail(t, "a tick was taken after Close")
	default:
	}

	export(t, exp, w.record("f1", 2))

	ticks <- w.table.Now()

	ticks <- w.table.Now()

	require.NoError(t, exp.Close())
	w.converge()
	w.both(t, "f1", 3)
}

// An interval that the poller refuses means that the loop never runs: the exporter says so in its log, and still writes
// at each Export.
func TestExporter_BackgroundRetry_RefusedInterval(t *testing.T) {
	t.Parallel()

	w := newWorld()
	exp := w.writer(t, w.table.Region(eastRegion))
	exp.RetryInterval = -time.Second

	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{w.record("f1", 4)}))
	require.NoError(t, exp.Close())
	w.converge()

	assert.Equal(t, 1, logs.FilterMessageSnippet("could not start its background retry").Len())
	w.both(t, "f1", 4)
}
