package dynamodbexporter_test

import (
	"context"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// export delivers records to the exporter once, the way the manager does: it never delivers them again.
func export(t *testing.T, exp *dynamodbexporter.Exporter, records ...*exporter.UsageEvent) {
	t.Helper()

	events := make([]exporter.ExportableEvent, len(records))
	for i, record := range records {
		events[i] = record
	}

	require.NoError(t, exp.Export(t.Context(), events))
}

func (w *world) record(flag string, count int64) *exporter.UsageEvent {
	return usageEvent(globalSet, flag, count, w.table.Now())
}

func (w *world) both(t *testing.T, flag string, want int64) {
	t.Helper()

	for _, region := range []string{eastRegion, westRegion} {
		assert.Equal(t, want, w.read(t, region, flag), region+" "+flag)
	}
}

// A write that keeps failing, with new records every flush: the counts that landed are never counted again. The sum
// is what was delivered, exactly (the old design counted the same records again in every cycle: 180 for 30).
func TestGlobalTable_RepeatedFailedFlushCountsEachRecordOnce(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	bad.set("f2", outageNotApplied)

	for range 5 {
		export(t, exp, w.record("f2", 1), w.record("f1", 3), w.record("f1", 3))
		w.table.Advance(time.Second)
	}

	assert.Equal(t, 2, exp.Stats().Dirty, "the hour and the day of f2")

	bad.set("", outageNone)
	export(t, exp, w.record("f2", 1), w.record("f1", 3), w.record("f1", 3))
	w.converge()

	w.both(t, "f1", 36)
	w.both(t, "f2", 6)
	assert.Zero(t, exp.Stats().Dirty)
}

// The failed write landed on east, the next flush goes to west and the one after to east again, inside the lag: no
// delivered record is lost (the old design counted 14 where 16 were delivered or landed).
func TestGlobalTable_RoutingFlipAfterFailedFlushLosesNothing(t *testing.T) {
	t.Parallel()

	w := newWorld()
	route := &routing{region: eastRegion}
	bad := &outage{client: w.table.Routed(route.get)}
	exp := w.writer(t, bad)

	bad.set("f2", outageNotApplied)
	export(t, exp, w.record("f1", 10), w.record("f2", 1))
	bad.set("", outageNone)
	w.table.Advance(time.Second)

	route.set(westRegion)
	export(t, exp, w.record("f1", 2))
	w.table.Advance(time.Second)

	route.set(eastRegion)
	export(t, exp, w.record("f1", 4))
	w.converge()

	w.both(t, "f1", 16)
	w.both(t, "f2", 1)
}

// Some keys fail and the others land; the next flush writes the failed ones with the total they have then.
func TestGlobalTable_PartialFailureThenSuccess(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	bad.set("f2", outageNotApplied)
	export(t, exp, w.record("f1", 5), w.record("f2", 7))
	bad.set("", outageNone)
	w.table.Advance(time.Second)
	export(t, exp, w.record("f1", 2))
	w.converge()

	w.both(t, "f1", 7)
	w.both(t, "f2", 7)
}

// The store is down for five flushes: after it is back one write for each key carries everything.
func TestGlobalTable_TotalOutageThenRecovery(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	bad.set("", outageNotApplied)

	for range 5 {
		export(t, exp, w.record("f1", 1), w.record("f2", 2))
		w.table.Advance(time.Second)
	}

	assert.Equal(t, 4, exp.Stats().Dirty, "an hour and a day for each flag")

	bad.set("", outageNone)
	export(t, exp, w.record("f1", 1))
	w.converge()

	w.both(t, "f1", 6)
	w.both(t, "f2", 10)
	assert.Equal(
		t, 6, w.table.Stats(eastRegion).Writes, "2 last uses, then one write for each of the 4 counters")
}

// The answer is lost although the write was applied: counted once.
func TestGlobalTable_LostAnswerCountsOnce(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	bad.set("", outageLostAnswer)
	export(t, exp, w.record("f1", 5))
	bad.set("", outageNone)
	w.table.Advance(time.Second)
	export(t, exp, w.record("f1", 2))
	w.converge()

	w.both(t, "f1", 7)
}

// A request that was delayed reaches ANOTHER replica after a larger total was written: the replica takes it, and it
// wins last-writer-wins, so the total is wrong for a while. The next write of the key, or the seal after the bucket
// closed, writes the larger total again.
func TestGlobalTable_DelayedOlderRequestIsHealedBySeal(t *testing.T) {
	t.Parallel()

	w := newWorld()
	route := &routing{region: eastRegion}
	rec := &recorder{client: w.table.Routed(route.get)}
	exp := w.writer(t, rec)

	export(t, exp, w.record("f1", 5))

	rec.mu.Lock()

	var older int

	for i, call := range rec.calls {
		if strings.HasPrefix(attr(call.Key["pk"]), "u3#h#") {
			older = i
		}
	}

	delayed := rec.calls[older]
	rec.mu.Unlock()

	w.table.Advance(time.Second)
	route.set(westRegion)
	export(t, exp, w.record("f1", 3))
	w.table.Advance(time.Second)

	// the old request arrives at east, where the 8 has not arrived yet
	_, err := w.table.Region(eastRegion).UpdateItem(t.Context(), delayed)
	require.NoError(t, err)
	w.converge()

	w.both(t, "f1", 5) // wrong: 8 were counted, and the table keeps the later request

	// the hour is over by more than the lateness: the next flush seals it
	w.table.Advance(2 * time.Hour)
	export(t, exp, w.record("f9", 1))
	w.converge()

	w.both(t, "f1", 8)
}

// Clocks that differ between the replicas make last-writer-wins keep the smaller total; the seal writes the larger
// one again with a later time.
func TestGlobalTable_ClockSkewIsHealedBySeal(t *testing.T) {
	t.Parallel()

	w := newWorld()
	w.table.SetSkew(eastRegion, 10*time.Second)

	route := &routing{region: eastRegion}
	exp := w.writer(t, w.table.Routed(route.get))

	export(t, exp, w.record("f1", 5))
	w.table.Advance(time.Second)
	route.set(westRegion)
	export(t, exp, w.record("f1", 3))
	w.converge()

	w.both(t, "f1", 5) // the east clock is ahead: its write looks later

	w.table.Advance(2 * time.Hour)
	export(t, exp, w.record("f9", 1))
	w.converge()

	w.both(t, "f1", 8)
}

// A delete that replicates (a clean-up job) older than the next write of the key does not take the count away.
func TestGlobalTable_ReplicatedDeleteBeforeNextWrite(t *testing.T) {
	t.Parallel()

	w := newWorld()
	route := &routing{region: eastRegion}
	exp := w.writer(t, w.table.Routed(route.get))

	export(t, exp, w.record("f1", 5))
	w.table.Advance(time.Second)

	deleted := 0

	for _, item := range w.table.Items(eastRegion) {
		if strings.HasPrefix(attr(item["pk"]), "u3#h#") {
			require.True(t, w.table.Delete(eastRegion, attr(item["pk"]), attr(item["sk"])))

			deleted++
		}
	}

	require.Equal(t, 1, deleted, "the one hourly item of f1")

	w.table.Advance(time.Second)
	route.set(westRegion)
	export(t, exp, w.record("f1", 3))
	w.converge()

	w.both(t, "f1", 8)
}

// Records that come in the same second, with nothing between them, are counted exactly.
func TestGlobalTable_SameSecondRecords(t *testing.T) {
	t.Parallel()

	w := newWorld()
	exp := w.writer(t, w.table.Region(eastRegion))

	export(t, exp, w.record("f1", 1))
	export(t, exp, w.record("f1", 2), w.record("f1", 3))
	export(t, exp, w.record("f1", 4))
	w.converge()

	w.both(t, "f1", 10)
}

// A total that could not be written survives the time at which a clean total would be forgotten, and is written when
// the store is back.
func TestGlobalTable_DirtyKeysSurviveEvictionTime(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	bad.set("", outageNotApplied)
	export(t, exp, w.record("f1", 5))
	w.table.Advance(3 * time.Hour)
	export(t, exp, w.record("f2", 1))
	assert.Equal(t, 4, exp.Stats().Tracked, "the old hour is held: it is dirty")

	bad.set("", outageNone)
	export(t, exp, w.record("f2", 1))
	w.converge()

	w.both(t, "f1", 5)
	assert.Zero(t, exp.Stats().Dirty)
}

// A total that stayed unwritten for a day after its bucket closed is dropped, and counted.
func TestGlobalTable_AgeCapDropsAndCounts(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	logger, logs := slogutil.NewObserver(-8)

	bad.set("", outageNotApplied)
	export(t, exp, w.record("f1", 5))
	assert.Equal(t, 2, exp.Stats().Dirty)

	w.table.Advance(26 * time.Hour)
	require.NoError(t, exp.Export(logctx.With(t.Context(), logger), []exporter.ExportableEvent{w.record("f2", 1)}))
	assert.Equal(t, 1, logs.FilterMessageSnippet("stayed unwritten").Len())

	stats := exp.Stats()
	assert.Equal(t, 1, stats.Aged, "the hour of f1 is a day past its end; its day is not")
	assert.Equal(t, 3, stats.Dirty, "the day of f1 and the hour and the day of f2")
}

// The exporter closes with the store down: the counts that could not be written are logged and reported.
func TestExporter_Close_StoreDown(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)
	logger, logs := slogutil.NewObserver(-8)

	bad.set("", outageNotApplied)
	require.NoError(t, exp.Export(logctx.With(t.Context(), logger), []exporter.ExportableEvent{w.record("f1", 5)}))

	err := exp.Close()
	require.ErrorIs(t, err, dynamodbexporter.ErrWrite)
	assert.Equal(t, 2, exp.Stats().Lost)
	assert.Equal(t, 1, logs.FilterMessageSnippet("they are lost").Len())
}

// A total that passes the age cap only in the final flush is lost too: Close reports it.
func TestExporter_Close_ReportsAgedOutTotals(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	bad.set("", outageNotApplied)
	export(t, exp, w.record("f1", 5))

	w.table.Advance(26 * time.Hour)

	err := exp.Close()
	require.ErrorIs(t, err, dynamodbexporter.ErrWrite)
	// the daily total is dirty and the hourly one has aged out: the daily one alone would make it 1
	assert.Equal(t, 2, exp.Stats().Lost)
}

// The exporter closes after the store is back: the final flush writes what was dirty.
func TestExporter_Close_WritesDirty(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &outage{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)

	bad.set("", outageNotApplied)
	export(t, exp, w.record("f1", 5))
	bad.set("", outageNone)

	require.NoError(t, exp.Close())
	w.converge()

	w.both(t, "f1", 5)
	assert.Zero(t, exp.Stats().Dirty)
}

func TestExporter_Close_NoClient(t *testing.T) {
	t.Parallel()

	require.NoError(t, (&dynamodbexporter.Exporter{}).Close())
}

// The last use of a flag is written the first time the relay sees it, then at most once in ten minutes, and always by
// the final flush.
func TestExporter_Export_LastUseThrottle(t *testing.T) {
	t.Parallel()

	client := &fake{}
	current := now()
	exp := newExporter(t, client)
	exp.Now = func() time.Time { return current }

	const last = "u1#last#a | f1"

	flush := func() {
		require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f1", 1, current)}))
	}

	flush()
	assert.Equal(t, 1, client.tried(last), "the first use in the process")

	current = current.Add(time.Minute)

	flush()
	flush()
	assert.Equal(t, 1, client.tried(last), "inside the interval")

	current = current.Add(9 * time.Minute)

	flush()
	assert.Equal(t, 2, client.tried(last), "ten minutes after the last write")

	current = current.Add(time.Minute)

	flush()
	assert.Equal(t, 2, client.tried(last))

	require.NoError(t, exp.Close())
	assert.Equal(t, 3, client.tried(last), "the final flush writes the last use that is waiting")
}

// A fixed seed: failures, routing flips and lag in random order, two writers; once the store is back and both
// exporters closed, the sum is what was delivered.
func TestGlobalTable_RandomInterleavingConverges(t *testing.T) {
	t.Parallel()

	w := newWorld()
	flags := []string{"f1", "f2", "f3"}
	random := rand.New(rand.NewPCG(7, 11))

	type relay struct {
		route *routing
		bad   *outage
		exp   *dynamodbexporter.Exporter
	}

	relays := make([]relay, 2)
	for i := range relays {
		route := &routing{region: eastRegion}
		bad := &outage{client: w.table.Routed(route.get)}
		relays[i] = relay{route: route, bad: bad, exp: w.writer(t, bad)}
	}

	delivered := map[string]int64{}

	for range 80 {
		pick := relays[random.IntN(len(relays))]
		pick.route.set([]string{eastRegion, westRegion}[random.IntN(2)])
		pick.bad.set("", []outageMode{outageNone, outageNone, outageNotApplied, outageLostAnswer}[random.IntN(4)])

		records := make([]*exporter.UsageEvent, 0, 3)

		for range 1 + random.IntN(3) {
			flag := flags[random.IntN(len(flags))]
			count := int64(1 + random.IntN(5))
			delivered[flag] += count

			records = append(records, w.record(flag, count))
		}

		export(t, pick.exp, records...)
		w.table.Advance(time.Duration(random.IntN(4)) * time.Second)
	}

	for _, each := range relays {
		each.bad.set("", outageNone)
		require.NoError(t, each.exp.Close())
	}

	w.converge()

	for _, flag := range flags {
		w.both(t, flag, delivered[flag])
	}
}

// Flags of 992 to 1,003 bytes were stored by earlier versions in the shared counters: they are still read, by name and
// in the whole set.
func TestGlobalTable_LegacyLongFlagIsRead(t *testing.T) {
	t.Parallel()

	w := newWorld()
	flag := strings.Repeat("k", 1000)

	require.NoError(t, oldShape(w.table.Region(eastRegion), flag, 7))
	w.converge()

	w.both(t, flag, 7)
}

// Clocks that differ between the replicas also keep the smaller total of a late item (a record of a bucket that the
// writer no longer holds); the late item is sealed when it has been idle, with a later time, so it is not forgotten
// with the smaller total stored.
func TestGlobalTable_ClockSkewIsHealedForLateItem(t *testing.T) {
	t.Parallel()

	w := newWorld()
	w.table.SetSkew(eastRegion, 10*time.Second)

	route := &routing{region: eastRegion}
	exp := w.writer(t, w.table.Routed(route.get))

	// three hours later: the hour is over by more than the lateness, and this writer holds nothing of it
	w.table.Advance(3 * time.Hour)
	export(t, exp, usageEvent(globalSet, "f1", 5, start()))
	w.table.Advance(time.Second)
	route.set(westRegion)
	export(t, exp, usageEvent(globalSet, "f1", 3, start()))
	w.converge()

	w.both(t, "f1", 5) // the east clock is ahead: its write looks later

	// the late item is idle for an hour: the next flush seals it
	w.table.Advance(2 * time.Hour)
	export(t, exp, w.record("f9", 1))
	w.converge()

	w.both(t, "f1", 8)
}

// slowClient runs a hook inside the first last-use call of a flush.
type slowClient struct {
	client dynamodbexporter.Client
	hook   func()
	once   sync.Once
}

func (c *slowClient) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	if !strings.HasPrefix(attr(req.Key["pk"]), "u3#") {
		c.once.Do(c.hook)
	}

	out, err := c.client.UpdateItem(ctx, req, opts...)

	return out, wrapped(err)
}

// A use that comes in while an older last use is being written stays dirty: the flush that wrote the older one does
// not clear the newer, and the close writes it.
func TestGlobalTable_NewerLastUseSurvivesOlderWrite(t *testing.T) {
	t.Parallel()

	w := newWorld()
	slow := &slowClient{client: w.table.Region(eastRegion)}
	exp := w.writer(t, slow)

	newer := start().Add(time.Minute)
	slow.hook = func() {
		// the write phase is taken: the export counts its record and returns when its context has ended
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		assert.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usageEvent(globalSet, "f1", 1, newer)}))
	}

	export(t, exp, usageEvent(globalSet, "f1", 1, start()))
	require.NoError(t, exp.Close())
	w.converge()

	reader, err := dynamodbstore.New(
		w.table.Region(westRegion),
		dynamodbstore.WithTable(globalTable),
		dynamodbstore.WithNow(w.table.Now),
	)
	require.NoError(t, err)

	got, err := reader.LastUsed(t.Context(), globalSet, []string{"f1"})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, newer.Unix(), got[0].At.Unix())
}
