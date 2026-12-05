package events_test

import (
	"cmp"
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
)

var usageEpoch = time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)

// usageClock is a clock the test sets.
type usageClock struct{ ns atomic.Int64 }

func (c *usageClock) Now() time.Time   { return time.Unix(0, c.ns.Load()).UTC() }
func (c *usageClock) Set(at time.Time) { c.ns.Store(at.UnixNano()) }

func newUsageClock() *usageClock {
	clk := &usageClock{}
	clk.Set(usageEpoch)

	return clk
}

// usageRuntime is a runtime with a ledger, the exporters of the document, and ticks that end the windows.
type usageRuntime struct {
	rt     *events.Runtime
	ledger *usage.Ledger
	clk    *usageClock
	ticks  chan time.Time
}

const usageDoc = "version: 2\nexporters:\n"

func newUsageRuntime(tb testing.TB, exporters string, queue int) *usageRuntime {
	tb.Helper()

	cfg, opts := parseDoc(tb, usageDoc+exporters, nil)
	clk := newUsageClock()
	ledger := usage.NewLedger(clk.Now)
	ticks := make(chan time.Time)

	rt := newRuntime(tb, &events.RuntimeConfig{
		Builder: events.Builder{Secrets: opts}, Usage: ledger, UsageTicks: ticks, Now: clk.Now, QueueSize: queue,
	})

	_, err := rt.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(tb, err)

	return &usageRuntime{rt: rt, ledger: ledger, clk: clk, ticks: ticks}
}

// endWindow ends a window at the instant and waits until its records are handed to the exporters.
func (u *usageRuntime) endWindow(tb testing.TB, at time.Time) {
	tb.Helper()

	before := u.ledger.Stats().Drains

	u.clk.Set(at)

	select {
	case u.ticks <- at:
	case <-time.After(wait):
		require.FailNow(tb, "the window did not end")
	}

	assert.Eventually(tb, func() bool { return u.ledger.Stats().Drains > before }, wait, time.Millisecond)
}

// usageLines are the records written to the files of dir, by end of window and key: the workers of the dispatcher
// hand the records over in any order.
func usageLines(tb testing.TB, dir string) []map[string]any {
	tb.Helper()

	docs := lines(tb, dir)

	slices.SortFunc(docs, func(a, b map[string]any) int {
		return cmp.Or(
			cmp.Compare(fmt.Sprint(a["windowEnd"]), fmt.Sprint(b["windowEnd"])),
			cmp.Compare(fmt.Sprint(a[keyField]), fmt.Sprint(b[keyField])),
		)
	})

	return docs
}

// one flag record as the JSON line of the file exporter has it.
func usageDoc1(flagSet, key string, count int, last, start, end time.Time) map[string]any {
	return map[string]any{
		labelKind: "usage", "flagSet": flagSet, "key": key, "count": float64(count),
		"lastUsed":     last.Format("2006-01-02T15:04:05.000Z"),
		"windowStart":  start.Format("2006-01-02T15:04:05.000Z"),
		"windowEnd":    end.Format("2006-01-02T15:04:05.000Z"),
		"creationDate": float64(end.Unix()),
	}
}

// An exporter of eventType usage gets one record for each flag that was used in a window, written by the normal bulk
// write of its kind, and no other exporter gets a usage record: not the one of feature events, not the one of tracking
// events. Each window has its own records.
func TestRuntime_UsageRecords(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	featuresDir, trackingDir, usageDir := filepath.Join(base, "f"), filepath.Join(base, "t"), filepath.Join(base, "u")

	exporters := strings.NewReplacer("%F%", featuresDir, "%T%", trackingDir, "%U%", usageDir).Replace(
		"  features: {kind: file, outputDir: %F%, format: json, flushInterval: 1h}\n" +
			"  tracked: {kind: file, outputDir: %T%, format: json, flushInterval: 1h, eventType: tracking}\n" +
			"  usage: {kind: file, outputDir: %U%, format: json, flushInterval: 1h, eventType: usage}\n")

	rig := newUsageRuntime(t, exporters, 0)
	require.NoError(t, rig.rt.Start(context.Background(), nil))

	assert.True(t, rig.ledger.Enabled(), "an exporter of usage records turns the counting on")

	set := rig.ledger.Retain("tenant", 3, slices.Values([]string{"a", "b", "c"}))

	// window 1: a twice (the last at +7 s), b once through a whole answer
	rig.clk.Set(usageEpoch.Add(3 * time.Second))
	set.CountList([]string{"a"})
	rig.clk.Set(usageEpoch.Add(7 * time.Second))
	set.CountList([]string{"a", "b"})
	rig.endWindow(t, usageEpoch.Add(time.Minute))

	// window 2: only c
	rig.clk.Set(usageEpoch.Add(90 * time.Second))
	set.CountList([]string{"c"})
	rig.endWindow(t, usageEpoch.Add(2*time.Minute))

	assert.Equal(t, usage.Stats{Flags: 3, Drains: 2, Queued: 3, Enabled: true}, rig.ledger.Stats())

	_, err := rig.rt.Shutdown(bounded(t))
	require.NoError(t, err)

	minute, two := usageEpoch.Add(time.Minute), usageEpoch.Add(2*time.Minute)

	assert.Equal(t, []map[string]any{
		usageDoc1("tenant", "a", 2, usageEpoch.Add(7*time.Second), usageEpoch, minute),
		usageDoc1("tenant", "b", 1, usageEpoch.Add(7*time.Second), usageEpoch, minute),
		usageDoc1("tenant", "c", 1, usageEpoch.Add(90*time.Second), minute, two),
	}, usageLines(t, usageDir), "one record for each flag used in the window, none for a flag that was not")

	assert.Empty(t, lines(t, featuresDir), "a feature exporter takes no usage record")
	assert.Empty(t, lines(t, trackingDir), "a tracking exporter takes no usage record")
}

// A usage exporter takes the usage records and no feature event: its stream holds one kind.
func TestRuntime_UsageExporterTakesNoFeatureEvent(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")

	rig := newUsageRuntime(t, "  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n", 0)
	require.NoError(t, rig.rt.Start(context.Background(), nil))

	assert.False(t, rig.rt.Collect(&exporter.FeatureEvent{Kind: "feature", Key: "f"}), "no exporter of feature events")

	_, err := rig.rt.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Empty(t, lines(t, usageDir))
}

// With no exporter of usage records nothing is counted: the ledger is off, a window moves nothing, no record is made
// and the status has no usage.
func TestRuntime_UsageWithoutAnExporter(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "f")
	rig := newUsageRuntime(t, "  features: {kind: file, outputDir: "+dir+", format: json, flushInterval: 1h}\n", 0)
	require.NoError(t, rig.rt.Start(context.Background(), nil))

	assert.False(t, rig.ledger.Enabled())

	set := rig.ledger.Retain("tenant", 1, slices.Values([]string{"a"}))
	set.CountAll()
	set.CountList([]string{"a"})
	assert.True(t, set.Count("a"))

	// the loop takes a tick only when it is done with the one before: two ticks, one window of nothing each
	for range 2 {
		select {
		case rig.ticks <- usageEpoch:
		case <-time.After(wait):
			require.FailNow(t, "the loop is not taking ticks")
		}
	}

	assert.Equal(t, usage.Stats{Flags: 1}, rig.ledger.Stats(), "no count, no window")
	assert.Zero(t, rig.rt.Status().Usage)
	assert.Zero(t, rig.rt.Status().Queue.Accepted)

	_, err := rig.rt.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Empty(t, lines(t, dir))
}

// The answers served since the last window are in the exporters before they drain: the graceful shutdown ends the last
// window.
func TestRuntime_UsageFlushedOnShutdown(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")
	rig := newUsageRuntime(t, "  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n", 0)
	require.NoError(t, rig.rt.Start(context.Background(), nil))

	set := rig.ledger.Retain("tenant", 2, slices.Values([]string{"a", "b"}))

	rig.clk.Set(usageEpoch.Add(5 * time.Second))
	set.CountAll()
	set.CountAll()
	set.Count("a")

	rig.clk.Set(usageEpoch.Add(10 * time.Second))

	_, err := rig.rt.DrainEvents(bounded(t))
	require.NoError(t, err)

	end := usageEpoch.Add(10 * time.Second)

	assert.Equal(t, []map[string]any{
		usageDoc1("tenant", "a", 3, usageEpoch.Add(5*time.Second), usageEpoch, end),
		usageDoc1("tenant", "b", 2, usageEpoch.Add(5*time.Second), usageEpoch, end),
	}, usageLines(t, usageDir))

	// a second drain finds nothing new
	_, err = rig.rt.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Len(t, usageLines(t, usageDir), 2)
}

// A queue that refuses a record keeps its count in the ledger: the drop is counted like every other drop of the queue,
// the record is counted as deferred, and the flags stay pending. The queue holds one event and nothing takes it (the
// dispatcher is not started), so the first record is taken and the others are refused.
func TestRuntime_UsageRefusedByAFullQueue(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")
	rig := newUsageRuntime(t, "  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n", 1)

	set := rig.ledger.Retain("tenant", 3, slices.Values([]string{"a", "b", "c"}))
	set.CountAll()

	_, err := rig.rt.DrainEvents(bounded(t))
	require.NoError(t, err)

	status := rig.rt.Status()

	assert.Equal(t, events.UsageStatus{Flags: 3, Pending: 2, Windows: 1, Queued: 1, Deferred: 2}, status.Usage)
	assert.Equal(t, uint64(2), status.Queue.Dropped.QueueFull, "the refusal is counted as every drop of the queue")
	assert.Equal(t, uint64(1), status.Queue.Accepted)
}

// The refused records of a window come back in the next one, with the window they began in.
func TestUsageEmitter_Flush(t *testing.T) {
	t.Parallel()

	clk := newUsageClock()
	ledger := usage.NewLedger(clk.Now)
	ledger.SetEnabled(true)

	var (
		taken   []*exporter.UsageEvent
		refuse  = true
		collect = func(event events.Event) bool {
			if refuse {
				return false
			}

			record, ok := event.(*exporter.UsageEvent)
			require.True(t, ok)

			taken = append(taken, record)

			return true
		}
	)

	emitter := events.NewUsageEmitter(&events.UsageEmitterConfig{Ledger: ledger, Collect: collect, Now: clk.Now})
	set := ledger.Retain("tenant", 2, slices.Values([]string{"a", "b"}))

	clk.Set(usageEpoch.Add(10 * time.Second))
	set.CountList([]string{"a", "b"})
	clk.Set(usageEpoch.Add(time.Minute))
	emitter.Flush()

	assert.Empty(t, taken)
	assert.Equal(t, usage.Stats{Flags: 2, Pending: 2, Drains: 1, Deferred: 2, Enabled: true}, emitter.Stats())

	refuse = false

	clk.Set(usageEpoch.Add(70 * time.Second))
	set.CountList([]string{"a"})
	clk.Set(usageEpoch.Add(2 * time.Minute))
	emitter.Flush()

	require.Len(t, taken, 2)
	assert.Equal(t, exporter.NewUsageEvent("tenant", "a", 2, usageEpoch.Add(70*time.Second), usageEpoch,
		usageEpoch.Add(2*time.Minute)), taken[0], "the count of both windows, from the start of the first")
	assert.Equal(t, exporter.NewUsageEvent("tenant", "b", 1, usageEpoch.Add(10*time.Second), usageEpoch,
		usageEpoch.Add(2*time.Minute)), taken[1])
	assert.Equal(t, usage.Stats{Flags: 2, Drains: 2, Queued: 2, Deferred: 2, Enabled: true}, emitter.Stats())

	// nothing was used since: the next window is empty
	clk.Set(usageEpoch.Add(3 * time.Minute))
	emitter.Flush()
	assert.Len(t, taken, 2)
}

// The window of the emitter is the shortest flush interval of the exporters of usage records, and none turns the
// counting off.
func TestUsageEmitter_SetWindow(t *testing.T) {
	t.Parallel()

	ledger := usage.NewLedger(nil)
	emitter := events.NewUsageEmitter(&events.UsageEmitterConfig{Ledger: ledger, Collect: func(events.Event) bool { return true }})

	emitter.SetWindow(time.Minute)
	assert.True(t, ledger.Enabled())

	emitter.SetWindow(0)
	assert.False(t, ledger.Enabled())
}

// The usage records are in the metrics: what the exporters took, what they refused and what waits for the next window.
func TestCollector_Usage(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")
	rig := newUsageRuntime(t, "  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n", 0)
	require.NoError(t, rig.rt.Start(context.Background(), nil))

	set := rig.ledger.Retain("tenant", 3, slices.Values([]string{"a", "b", "c"}))
	set.CountList([]string{"a", "b"})

	got := gather(t, rig.rt)
	assert.Equal(t, 2, find(t, got["semaphore_usage_flags_pending"], nil).value)

	rig.endWindow(t, usageEpoch.Add(time.Minute))

	got = gather(t, rig.rt)
	assert.Equal(t, 0, find(t, got["semaphore_usage_flags_pending"], nil).value)
	assert.Equal(t, 2, find(t, got["semaphore_usage_records_total"], map[string]string{"result": "queued"}).value)
	assert.Equal(t, 0, find(t, got["semaphore_usage_records_total"], map[string]string{"result": "deferred"}).value)
}

// A usage entry is built with the fields of a usage record: a template that reads a feature field is refused, and so is
// the exporter that has nothing to make of a count.
func TestBuilder_UsageEntries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		entry   bootstrap.Exporter
		wantErr error
	}{
		{name: "a log of usage", entry: bootstrap.Exporter{Kind: bootstrap.ExporterLog, EventType: events.EventTypeUsage}},
		{
			name: "a log template with usage fields",
			entry: bootstrap.Exporter{
				Kind: bootstrap.ExporterLog, EventType: events.EventTypeUsage,
				LogFormat: "{{ .FlagSet}} {{ .Key}} {{ .Count}} {{ .LastUsed}} {{ .WindowStart}} {{ .WindowEnd}} {{ .FormattedDate}}",
			},
		},
		{
			name: "a log template with a feature field",
			entry: bootstrap.Exporter{
				Kind: bootstrap.ExporterLog, EventType: events.EventTypeUsage, LogFormat: "{{ .Variation}}",
			},
			wantErr: events.ErrInvalidSettings,
		},
		{
			name:    "opentelemetry has nothing to make of a count",
			entry:   bootstrap.Exporter{Kind: bootstrap.ExporterOTel, EventType: events.EventTypeUsage},
			wantErr: events.ErrUnsupportedEventType,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			defs, err := events.Builder{}.Exporters(context.Background(), events.Specs{
				Exporters: map[string]bootstrap.Exporter{"e": tt.entry},
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			require.Len(t, defs, 1)
			assert.Equal(t, events.EventTypeUsage, defs[0].EventType)
		})
	}
}
