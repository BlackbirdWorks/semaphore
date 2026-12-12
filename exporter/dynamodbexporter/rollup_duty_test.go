package dynamodbexporter_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// relay is a relay instance: an exporter driven by ticks, with a fixed jitter of zero (a bucket is due at its pass
// time).
type relay struct {
	t         *testing.T
	exp       *dynamodbexporter.Exporter
	ticks     chan time.Time
	rollTicks chan time.Time
}

func (w *world) relayOn(t *testing.T, client dynamodbexporter.Client) *relay {
	t.Helper()

	ticks := make(chan time.Time)
	rollTicks := make(chan time.Time)
	exp := w.writer(t, client)
	exp.Ticks = ticks
	exp.RollUpTicks = rollTicks
	exp.Jitter = func(time.Duration) time.Duration { return 0 }

	return &relay{t: t, exp: exp, ticks: ticks, rollTicks: rollTicks}
}

// tick runs one background pass of the retry loop and one round of the roll-up loop (when it runs), and waits until
// they are over (the second tick is taken after the first pass ended).
func (r *relay) tick(now time.Time) {
	r.ticks <- now

	r.ticks <- now

	r.roll(now)
}

// roll runs one round of the roll-up loop of the relay, if it has a roller.
func (r *relay) roll(now time.Time) {
	if r.exp.Roller == nil {
		return
	}

	rounds := r.exp.Stats().RollUpRounds

	r.rollTicks <- now

	require.Eventually(r.t, func() bool { return r.exp.Stats().RollUpRounds > rounds }, time.Minute, time.Millisecond)
}

// count makes the relay count a flag in the hour of the start.
func (w *world) count(t *testing.T, r *relay, flag string, n int64) {
	t.Helper()

	export(t, r.exp, w.record(flag, n))
}

type fleetOf struct {
	east, west []*relay
}

func (f fleetOf) all() []*relay { return slices.Concat(f.east, f.west) }

// A fleet of 3 relays in each of 2 regions counts one bucket; once it is due, each region folds it at most once, the
// others find the marker or the claim, and the readers take the cheap path.
func TestExporter_RollUpDuty_Fleet(t *testing.T) {
	t.Parallel()

	w := newWorld()

	var fleet fleetOf

	for range 3 {
		fleet.east = append(fleet.east, w.relayOn(t, w.table.Region(eastRegion)))
		fleet.west = append(fleet.west, w.relayOn(t, w.table.Region(westRegion)))
	}

	for _, r := range fleet.east {
		r.exp.Roller = w.roller(t, w.table.Region(eastRegion))
	}

	for _, r := range fleet.west {
		r.exp.Roller = w.roller(t, w.table.Region(westRegion))
	}

	want := map[string]int64{}

	for i, r := range fleet.all() {
		w.count(t, r, flagA, int64(i+1))
		w.count(t, r, flagB, 2)

		want[flagA] += int64(i + 1)
		want[flagB] += 2
	}

	w.converge()

	// nothing is due yet: no roll-up call
	queries := w.table.Stats(eastRegion).Queries

	for _, r := range fleet.all() {
		r.tick(w.table.Now())
	}

	w.table.Advance(firstPass())

	for _, r := range fleet.all() {
		r.tick(w.table.Now())
	}

	passes := func(rs []*relay) (int, int, int) {
		var folded, byMarker, byClaim int

		for _, r := range rs {
			stats := r.exp.Stats()
			folded += stats.RollUpPasses
			byMarker += stats.RollUpSkippedMarker
			byClaim += stats.RollUpSkippedClaim

			assert.Zero(t, stats.RollUpFailed)
		}

		return folded, byMarker, byClaim
	}

	// the hour and the day: the day is not due yet, so the three relays of a region owe one pass for the hour
	perRegion := make([]int, 0, 2)

	for name, rs := range map[string][]*relay{eastRegion: fleet.east, westRegion: fleet.west} {
		folded, byMarker, byClaim := passes(rs)

		perRegion = append(perRegion, folded)

		assert.Positive(t, folded, name+": the first relay folds the buckets that are due")
		assert.Equal(t, 2*folded, byMarker+byClaim, name+": the other two find every marker or claim of the first")
	}

	assert.Equal(t, perRegion[0], perRegion[1], "both regions fold the same buckets (nothing replicated between them)")

	assert.Positive(t, w.table.Stats(eastRegion).Queries-queries)

	w.converge()
	w.pastMargin()

	before := w.table.Stats(westRegion)
	assert.Equal(t, want, w.whole(t, westRegion))
	assert.Equal(t, 1, w.table.Stats(westRegion).Queries-before.Queries, "the readers take the cheap path")
}

// A count that arrives after the first pass is in the aggregate after the next pass; the final pass and the confirm
// pass mark the marker, the confirm one last.
func TestExporter_RollUpDuty_FinalPassCorrects(t *testing.T) {
	t.Parallel()

	w := newWorld()
	first := w.relayOn(t, w.table.Region(eastRegion))
	first.exp.Roller = w.roller(t, w.table.Region(eastRegion))

	w.count(t, first, flagA, 5)
	w.table.Advance(firstPass())
	first.tick(w.table.Now())

	markers, err := first.exp.Roller.PeekMarkers(t.Context(), []dynamodbrollup.BucketRef{
		{FlagSet: globalSet, Kind: store.Hour, Start: hourOfStart()},
	})
	require.NoError(t, err)
	assert.Equal(t, dynamoschema.PassFirst, int(markers[0].Pass))

	late := w.relayOn(t, w.table.Region(westRegion))
	export(t, late.exp, usageEvent(globalSet, flagA, 7, hourOfStart().Add(time.Minute)))
	w.converge()

	for _, row := range []struct {
		at        time.Time
		name      string
		wantPass  int
		wantFinal bool
		wantConf  bool
	}{
		{dynamoschema.SecondPassAt(hourEnd()), "second", dynamoschema.PassSecond, false, false},
		{dynamoschema.FinalPassAt(hourEnd()), "final", dynamoschema.PassFinal, true, false},
		{dynamoschema.ConfirmPassAt(hourEnd()), "confirm", dynamoschema.PassConfirm, true, true},
	} {
		w.table.Advance(row.at.Sub(w.table.Now()) + time.Minute)
		first.tick(w.table.Now())

		marker := markerAt(t, first.exp.Roller, store.Hour, hourOfStart())
		assert.Equal(t, row.wantPass, int(marker.Pass), row.name)
		assert.Equal(t, row.wantFinal, marker.Final, row.name)
		assert.Equal(t, row.wantConf, marker.Confirmed, row.name)
	}

	w.converge()
	w.table.Advance(dynamoschema.ReplicationMargin + time.Minute)
	assert.Equal(t, map[string]int64{flagA: 12}, w.whole(t, eastRegion))
}

// denying refuses the queries of the fold, as a relay without the permission is refused.
type denying struct {
	*ddbglobal.Client
}

func (denying) Query(
	context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	return nil, &smithy.GenericAPIError{Code: accessDenied, Message: modelMessage}
}

// A relay that may not query fails its passes with one log line, and reads stay right on the packed path.
func TestExporter_RollUpDuty_AccessDenied(t *testing.T) {
	t.Parallel()

	w := newWorld()
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	r := w.relayOn(t, w.table.Region(eastRegion))
	r.exp.Roller = w.roller(t, denying{Client: w.table.Region(eastRegion)})

	require.NoError(t, r.exp.Export(ctx, []exporter.ExportableEvent{w.record(flagA, 5)}))
	w.table.Advance(firstPass())

	// rounds 11 minutes apart: the first two fail (the bucket is left alone for 10, then 20 minutes), the third finds the
	// bucket backing off, the fourth fails again
	failed := make([]int, 0, 4)

	for range 4 {
		r.tick(w.table.Now())

		failed = append(failed, r.exp.Stats().RollUpFailed)

		w.table.Advance(dynamoschema.ClaimLife + time.Minute)
	}

	stats := r.exp.Stats()
	first := failed[0]
	assert.Positive(t, first, "the first round fails")
	assert.Equal(
		t,
		[]int{first, 2 * first, 2 * first, 3 * first},
		failed,
		"a failing bucket backs off: 10, then 20 minutes",
	)
	assert.Zero(t, stats.RollUpPasses)
	assert.Equal(t, 1, logs.FilterMessageSnippet("could not roll up").Len(), "one line, not one for each pass")

	w.converge()
	assert.Equal(t, map[string]int64{flagA: 5}, w.whole(t, eastRegion))
}

// With the roll-up off the relay makes no call for it.
func TestExporter_RollUpDuty_Off(t *testing.T) {
	t.Parallel()

	w := newWorld()
	r := w.relayOn(t, w.table.Region(eastRegion))

	w.count(t, r, flagA, 5)
	w.table.Advance(firstPass())

	before := w.table.Stats(eastRegion)

	r.tick(w.table.Now())

	after := w.table.Stats(eastRegion)
	assert.Equal(t, before.Queries, after.Queries)
	assert.Equal(t, before.Batches, after.Batches)
	assert.Equal(t, before.BatchWrites, after.BatchWrites)
	assert.Equal(t, dynamodbexporter.Stats{}.RollUpPasses, r.exp.Stats().RollUpPasses)
}

// hanging blocks the query of a fold until its context ends.
type hanging struct {
	*ddbglobal.Client

	started chan struct{}
	once    sync.Once
}

func (h *hanging) Query(
	ctx context.Context, _ *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	h.once.Do(func() { close(h.started) })

	<-ctx.Done()

	return nil, wrapped(ctx.Err())
}

// Close ends a fold that is out: it returns, and no goroutine is left (the test binary checks that).
func TestExporter_RollUpDuty_CloseDuringFold(t *testing.T) {
	t.Parallel()

	w := newWorld()
	slow := &hanging{Client: w.table.Region(eastRegion), started: make(chan struct{})}
	r := w.relayOn(t, w.table.Region(eastRegion))
	r.exp.Roller = w.roller(t, slow)

	w.count(t, r, flagA, 5)
	w.table.Advance(firstPass())

	r.rollTicks <- w.table.Now()

	<-slow.started

	require.NoError(t, r.exp.Close())
	assert.Zero(t, r.exp.Stats().RollUpPasses)
}

// markerAt is the marker of one bucket, read as the duty reads it.
func markerAt(
	t *testing.T, roller dynamodbexporter.Roller, res store.Granularity, start time.Time,
) dynamodbrollup.Marker {
	t.Helper()

	got, err := roller.PeekMarkers(
		t.Context(),
		[]dynamodbrollup.BucketRef{{FlagSet: globalSet, Kind: res, Start: start}},
	)
	require.NoError(t, err)
	require.Len(t, got, 1)

	return got[0]
}
