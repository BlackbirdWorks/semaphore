package dynamodbexporter_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// named reads one flag of the hour that holds the start, by name only.
func (w *world) named(t *testing.T, region, flag string) int64 {
	t.Helper()

	reader, err := dynamodbstore.New(w.table.Region(region), globalTable, dynamodbstore.WithNow(w.table.Now))
	require.NoError(t, err)

	got, err := reader.Counts(
		t.Context(), globalSet, store.Hour, hourOfStart(), hourOfStart().Add(time.Hour), []string{flag},
	)
	require.NoError(t, err)
	require.Len(t, got, 1)

	return got[0].Buckets[0].Count
}

// pastMargin moves the clock past the replication margin, so that the markers written so far are trusted by readers.
func (w *world) pastMargin() { w.table.Advance(dynamoschema.ReplicationMargin + time.Minute) }

func hourEnd() time.Time { return hourOfStart().Add(time.Hour) }

// onlyAggregatesLag keeps the items of the aggregate partitions (not their marker) away from the other region.
func onlyAggregatesLag(lag time.Duration) func(partition, sort string) (time.Duration, bool) {
	return func(partition, sort string) (time.Duration, bool) {
		if strings.HasPrefix(partition, "u4#") && sort != dynamoschema.MarkerSK {
			return lag, true
		}

		return 0, false
	}
}

// The marker reaches the other region before the aggregates it covers (items replicate on their own, in no order):
// a reader there never answers zero, neither inside the replication margin nor after it for a named flag.
func TestRollUp_MarkerReplicatesBeforeTheAggregates(t *testing.T) {
	t.Parallel()

	w := newWorld()
	w.table.SetItemLag(onlyAggregatesLag(6 * time.Hour))

	east := w.writer(t, w.table.Region(eastRegion))
	west := w.writer(t, w.table.Region(westRegion))
	w.flush(t, east, flagA, 10)
	w.flush(t, west, flagA, 5)
	w.table.Advance(time.Hour)
	w.table.Settle()
	w.table.SetItemLag(onlyAggregatesLag(6 * time.Hour))
	w.table.Advance(firstPass())

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	w.table.Advance(time.Minute)

	assert.Equal(
		t,
		int64(15),
		w.named(t, westRegion, flagA),
		"the marker is there, the aggregate is not, inside the margin",
	)
	assert.Equal(t, int64(15), w.read(t, westRegion, flagA), "named and whole agree")

	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)

	assert.Equal(t, int64(15), w.named(t, westRegion, flagA), "past the margin, the aggregate still not there")
}

// A record that is written after the first pass: a flag with an aggregate is stale until the next pass, a flag with
// none is right at once.
func TestRollUp_LateRecordAfterTheFirstPass(t *testing.T) {
	t.Parallel()

	w := newWorld()
	east := w.writer(t, w.table.Region(eastRegion))
	w.flush(t, east, flagA, 5)
	w.converge()
	w.table.Advance(firstPass())

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)

	late := w.writer(t, w.table.Region(westRegion))
	export(t, late, usageEvent(globalSet, flagA, 7, hourOfStart().Add(time.Minute)),
		usageEvent(globalSet, "late-only", 3, hourOfStart().Add(time.Minute)))
	w.converge()

	assert.Equal(t, int64(5), w.named(t, eastRegion, flagA), "a flag with an aggregate waits for the next pass")
	assert.Equal(
		t,
		int64(3),
		w.named(t, eastRegion, "late-only"),
		"a flag with no aggregate is read from its packed items",
	)

	w.table.Advance(6 * time.Hour)

	_, err = w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)

	assert.Equal(t, int64(12), w.named(t, eastRegion, flagA), "right after the next pass")
	assert.Equal(t, int64(3), w.named(t, eastRegion, "late-only"))
}

// Two regions write the final aggregates from different views; the confirm pass on the converged table corrects them.
func TestRollUp_ConfirmPassCorrectsTheFinalOne(t *testing.T) {
	t.Parallel()

	w := newWorld()
	w.table.SetLag(30 * time.Hour)

	east := w.writer(t, w.table.Region(eastRegion))
	west := w.writer(t, w.table.Region(westRegion))
	w.flush(t, east, flagA, 10)
	w.flush(t, west, flagA, 5)

	w.table.Advance(dynamoschema.FinalPassAt(hourEnd()).Sub(w.table.Now()) + time.Minute)

	_, err := w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	_, err = w.rollUp(t, w.table.Region(westRegion))
	require.NoError(t, err)

	w.table.Settle()
	w.table.Advance(time.Hour + time.Minute)

	_, err = w.rollUp(t, w.table.Region(eastRegion))
	require.NoError(t, err)

	w.table.Settle()
	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)

	w.both(t, flagA, 15)
}

// Every relay that counted a bucket is gone before its first pass; a new relay that counts other things folds it, the
// hour and (a day later) the day, though it never counted either.
func TestExporter_RollUpDuty_FleetReplaced(t *testing.T) {
	t.Parallel()

	w := newWorld()
	old := w.relayOn(t, w.table.Region(eastRegion))
	w.count(t, old, flagA, 5)
	w.converge()
	require.NoError(t, old.exp.Close())

	fresh := w.relayOn(t, w.table.Region(westRegion))
	fresh.exp.Roller = w.roller(t, w.table.Region(westRegion))

	w.table.Advance(firstPass())
	w.count(t, fresh, "other-flag", 1)
	fresh.tick(w.table.Now())

	marker, err := fresh.exp.Roller.Marker(t.Context(), globalSet, store.Hour, hourOfStart())
	require.NoError(t, err)
	assert.True(t, marker.Found, "the hour was folded by a relay that never counted it")

	day := hourOfStart().Truncate(24 * time.Hour)
	w.table.Advance(dynamoschema.FirstPassAt(day.Add(24*time.Hour)).Sub(w.table.Now()) + time.Minute)
	fresh.tick(w.table.Now())

	marker, err = fresh.exp.Roller.Marker(t.Context(), globalSet, store.Day, day)
	require.NoError(t, err)
	assert.True(t, marker.Found, "the day was folded by a relay that never counted it")
}

// On a converged table the number of a bucket never goes down across the switch from the packed items to the
// aggregates: before a pass, right after it (the marker is too young to be trusted) and past the margin, for every
// pass.
func TestRollUp_NumberNeverGoesDownAcrossTheSwitch(t *testing.T) {
	t.Parallel()

	w := newWorld()
	want := w.seed(t, 40)

	for _, at := range []time.Time{
		dynamoschema.FirstPassAt(hourEnd()), dynamoschema.SecondPassAt(hourEnd()),
		dynamoschema.FinalPassAt(hourEnd()), dynamoschema.ConfirmPassAt(hourEnd()),
	} {
		w.table.Advance(at.Sub(w.table.Now()) + time.Minute)

		assert.Equal(t, want, w.whole(t, eastRegion), "before the pass")

		_, err := w.rollUp(t, w.table.Region(eastRegion))
		require.NoError(t, err)
		w.converge()

		assert.Equal(t, want, w.whole(t, westRegion), "right after the pass")

		w.pastMargin()

		assert.Equal(t, want, w.whole(t, westRegion), "past the margin")
		assert.Equal(t, want["flag-3"], w.named(t, eastRegion, "flag-3"), "a named flag")
	}
}
