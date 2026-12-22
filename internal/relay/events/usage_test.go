package events_test

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/fileexporter"
	"github.com/blackbirdworks/semaphore/exporter/gcstorageexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// usageTheFlag is the value of a test record that several rows share.
const usageTheFlag = "the-flag"

// usageTenant is the value of a test record that several rows share.
const usageTenant = "tenant"

// labelResult is the label of the outcome of a usage record.
const labelResult = "result"

const usageDoc = "version: 2\nexporters:\n"

// usageClock is a clock the test sets.
type usageClock struct{ ns atomic.Int64 }

// usageRuntime is a runtime with a ledger, the exporters of the document, and ticks that end the windows.
type usageRuntime struct {
	runtime *events.Runtime
	ledger  *usage.Ledger
	clk     *usageClock
	ticks   chan time.Time
}

// usageEpoch() is the start of the first window of the tests: the one static instant of the clock of the package
// (see TestMain), the other instants of the tests are offsets of it.
func usageEpoch() time.Time { return clocktest.Instant() }

// usageText is an instant as a usage record writes it: RFC 3339, UTC, to the millisecond.
func usageText(at time.Time) string { return at.UTC().Format("2006-01-02T15:04:05.000Z07:00") }

func (c *usageClock) Now() time.Time { return time.Unix(0, c.ns.Load()).UTC() }

func (c *usageClock) Set(at time.Time) { c.ns.Store(at.UnixNano()) }

func newUsageClock() *usageClock {
	clk := &usageClock{}
	clk.Set(usageEpoch())

	return clk
}

func newUsageRuntime(tb testing.TB, exporters string, queue int) *usageRuntime {
	tb.Helper()

	cfg, opts := parseDoc(tb, usageDoc+exporters, nil)
	clk := newUsageClock()
	ledger := usage.NewLedger(clk.Now)
	ticks := make(chan time.Time)

	runtime := newRuntime(tb, &events.RuntimeConfig{
		Builder: events.Builder{Secrets: opts}, Usage: ledger, UsageTicks: ticks, Now: clk.Now, QueueSize: queue,
	})

	_, err := runtime.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(tb, err)

	return &usageRuntime{runtime: runtime, ledger: ledger, clk: clk, ticks: ticks}
}

// endWindow ends a window at the instant end and waits until its records are handed to the exporters.
func (u *usageRuntime) endWindow(tb testing.TB, end time.Time) {
	tb.Helper()

	before := u.ledger.Stats().Drains

	u.clk.Set(end)

	select {
	case u.ticks <- end:
	case <-time.After(wait):
		require.FailNow(tb, "the window did not end")
	}

	require.Eventually(tb, func() bool { return u.ledger.Stats().Drains > before }, wait, time.Millisecond)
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
func usageDoc1(key string, count int, last, start, end time.Time) map[string]any {
	return map[string]any{
		labelKind: "usage", "flagSet": usageTenant, "key": key, "count": float64(count),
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
	featuresDir := filepath.Join(base, "f")
	trackingDir := filepath.Join(base, "t")
	usageDir := filepath.Join(base, "u")

	exporters := strings.NewReplacer("%F%", featuresDir, "%T%", trackingDir, "%U%", usageDir).Replace(
		"  features: {kind: file, outputDir: %F%, format: json, flushInterval: 1h}\n" +
			"  tracked: {kind: file, outputDir: %T%, format: json, flushInterval: 1h, eventType: tracking}\n" +
			"  usage: {kind: file, outputDir: %U%, format: json, flushInterval: 1h, eventType: usage}\n")

	rig := newUsageRuntime(t, exporters, 0)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	assert.True(t, rig.ledger.Enabled(), "an exporter of usage records turns the counting on")

	set := rig.ledger.Retain("tenant", 3, slices.Values([]string{"a", "b", "c"}))

	// window 1: a twice (the last at +7 s), b once through a whole answer
	rig.clk.Set(usageEpoch().Add(3 * time.Second))
	set.CountList([]string{"a"})
	rig.clk.Set(usageEpoch().Add(7 * time.Second))
	set.CountList([]string{"a", "b"})
	rig.endWindow(t, usageEpoch().Add(time.Minute))

	// window 2: only c
	rig.clk.Set(usageEpoch().Add(90 * time.Second))
	set.CountList([]string{"c"})
	rig.endWindow(t, usageEpoch().Add(2*time.Minute))

	assert.Equal(t, usage.Stats{Flags: 3, Drains: 2, Queued: 3, Enabled: true}, rig.ledger.Stats())

	_, err := rig.runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	minute, two := usageEpoch().Add(time.Minute), usageEpoch().Add(2*time.Minute)

	assert.Equal(t, []map[string]any{
		usageDoc1("a", 2, usageEpoch().Add(7*time.Second), usageEpoch(), minute),
		usageDoc1("b", 1, usageEpoch().Add(7*time.Second), usageEpoch(), minute),
		usageDoc1("c", 1, usageEpoch().Add(90*time.Second), minute, two),
	}, usageLines(t, usageDir), "one record for each flag used in the window, none for a flag that was not")

	assert.Empty(t, lines(t, featuresDir), "a feature exporter takes no usage record")
	assert.Empty(t, lines(t, trackingDir), "a tracking exporter takes no usage record")
}

// A usage exporter takes the usage records and no feature event: its stream holds one kind.
func TestRuntime_UsageExporterTakesNoFeatureEvent(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")

	rig := newUsageRuntime(
		t,
		"  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n",
		0,
	)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	assert.False(t, rig.runtime.Collect(&exporter.FeatureEvent{
		Kind: "feature", Key: "f", ContextKind: "", UserKey: "", CreationDate: 0, Variation: "", Value: nil,
		Default: false, Version: "", Source: "", Metadata: nil,
	}), "no exporter of feature events")

	_, err := rig.runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Empty(t, lines(t, usageDir))
}

// With no exporter of usage records nothing is counted: the ledger is off, a window moves nothing, no record is made
// and the status has no usage.
func TestRuntime_UsageWithoutAnExporter(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "f")
	rig := newUsageRuntime(t, "  features: {kind: file, outputDir: "+dir+", format: json, flushInterval: 1h}\n", 0)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	assert.False(t, rig.ledger.Enabled())

	set := rig.ledger.Retain("tenant", 1, slices.Values([]string{"a"}))
	set.CountAll()
	set.CountList([]string{"a"})
	set.Count("a")

	deadline := time.NewTimer(wait)
	defer deadline.Stop()

	// the loop takes a tick only when it is done with the one before: two ticks, one window of nothing each
	for range 2 {
		select {
		case rig.ticks <- usageEpoch():
		case <-deadline.C:
			require.FailNow(t, "the loop is not taking ticks")
		}
	}

	assert.Equal(t, usage.Stats{Flags: 1}, rig.ledger.Stats(), "no count, no window")
	assert.Zero(t, rig.runtime.Status().Usage)
	assert.Zero(t, rig.runtime.Status().Queue.Accepted)

	_, err := rig.runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Empty(t, lines(t, dir))
}

// The answers served since the last window are in the exporters before they drain: the graceful shutdown ends the last
// window.
func TestRuntime_UsageFlushedOnShutdown(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")
	rig := newUsageRuntime(
		t,
		"  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n",
		0,
	)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	set := rig.ledger.Retain("tenant", 2, slices.Values([]string{"a", "b"}))

	rig.clk.Set(usageEpoch().Add(5 * time.Second))
	set.CountAll()
	set.CountAll()
	set.Count("a")

	rig.clk.Set(usageEpoch().Add(10 * time.Second))

	_, err := rig.runtime.DrainEvents(bounded(t))
	require.NoError(t, err)

	end := usageEpoch().Add(10 * time.Second)

	assert.Equal(t, []map[string]any{
		usageDoc1("a", 3, usageEpoch().Add(5*time.Second), usageEpoch(), end),
		usageDoc1("b", 2, usageEpoch().Add(5*time.Second), usageEpoch(), end),
	}, usageLines(t, usageDir))

	// a second drain finds nothing new
	_, err = rig.runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Len(t, usageLines(t, usageDir), 2)
}

// A queue that refuses a record keeps its count in the ledger: the drop is counted like every other drop of the queue,
// the record is counted as deferred, and the flags stay pending. The queue holds one event and nothing takes it (the
// dispatcher is not started), so the first record is taken and the others are refused.
func TestRuntime_UsageRefusedByAFullQueue(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")
	rig := newUsageRuntime(
		t,
		"  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n",
		1,
	)

	set := rig.ledger.Retain("tenant", 3, slices.Values([]string{"a", "b", "c"}))
	set.CountAll()

	_, err := rig.runtime.DrainEvents(bounded(t))
	require.NoError(t, err)

	status := rig.runtime.Status()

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

	clk.Set(usageEpoch().Add(10 * time.Second))
	set.CountList([]string{"a", "b"})
	clk.Set(usageEpoch().Add(time.Minute))
	emitter.Flush()

	assert.Empty(t, taken)
	assert.Equal(t, usage.Stats{Flags: 2, Pending: 2, Drains: 1, Deferred: 2, Enabled: true}, emitter.Stats())

	refuse = false

	clk.Set(usageEpoch().Add(70 * time.Second))
	set.CountList([]string{"a"})
	clk.Set(usageEpoch().Add(2 * time.Minute))
	emitter.Flush()

	require.Len(t, taken, 2)
	assert.Equal(t, exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     usageTenant,
		Key:         "a",
		Count:       2,
		LastUsed:    usageEpoch().Add(70 * time.Second),
		WindowStart: usageEpoch(),
		WindowEnd:   usageEpoch().Add(2 * time.Minute),
	}), taken[0], "the count of both windows, from the start of the first")
	assert.Equal(t, exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     usageTenant,
		Key:         "b",
		Count:       1,
		LastUsed:    usageEpoch().Add(10 * time.Second),
		WindowStart: usageEpoch(),
		WindowEnd:   usageEpoch().Add(2 * time.Minute),
	}), taken[1])
	assert.Equal(t, usage.Stats{Flags: 2, Drains: 2, Queued: 2, Deferred: 2, Enabled: true}, emitter.Stats())

	// nothing was used since: the next window is empty
	clk.Set(usageEpoch().Add(3 * time.Minute))
	emitter.Flush()
	assert.Len(t, taken, 2)
}

// The window of the emitter is the shortest flush interval of the exporters of usage records, and none turns the
// counting off.
func TestUsageEmitter_SetWindow(t *testing.T) {
	t.Parallel()

	ledger := usage.NewLedger(nil)
	emitter := events.NewUsageEmitter(
		&events.UsageEmitterConfig{Ledger: ledger, Collect: func(events.Event) bool { return true }},
	)

	emitter.SetWindow(time.Minute)
	assert.True(t, ledger.Enabled())

	emitter.SetWindow(0)
	assert.False(t, ledger.Enabled())
}

// The usage records are in the metrics: what the exporters took, what they refused and what waits for the next window.
func TestCollector_Usage(t *testing.T) {
	t.Parallel()

	usageDir := filepath.Join(t.TempDir(), "u")
	rig := newUsageRuntime(
		t,
		"  usage: {kind: file, outputDir: "+usageDir+", format: json, flushInterval: 1h, eventType: usage}\n",
		0,
	)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	set := rig.ledger.Retain("tenant", 3, slices.Values([]string{"a", "b", "c"}))
	set.CountList([]string{"a", "b"})

	got := gather(t, rig.runtime)
	assert.Equal(t, 2, find(t, got["semaphore_usage_flags_pending"], nil).value)

	rig.endWindow(t, usageEpoch().Add(time.Minute))

	got = gather(t, rig.runtime)
	assert.Equal(t, 0, find(t, got["semaphore_usage_flags_pending"], nil).value)
	assert.Equal(
		t,
		2,
		find(t, got["semaphore_usage_records_total"], map[string]string{labelResult: "queued"}).value,
	)
	assert.Equal(
		t,
		0,
		find(t, got["semaphore_usage_records_total"], map[string]string{labelResult: "deferred"}).value,
	)
}

// A usage entry is built with the fields of a usage record: a template that reads a feature field is refused, and so is
// the exporter that has nothing to make of a count.
func TestBuilder_UsageEntries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		entry   bootstrap.Exporter
	}{
		{
			name:  "a log of usage",
			entry: bootstrap.Exporter{Kind: bootstrap.ExporterLog, EventType: events.EventTypeUsage},
		},
		{
			name: "a log template with usage fields",
			entry: bootstrap.Exporter{
				Kind:      bootstrap.ExporterLog,
				EventType: events.EventTypeUsage,
				LogFormat: "{{ .FlagSet}} {{ .Key}} {{ .Count}} {{ .LastUsed}} {{ .WindowStart}} {{ .WindowEnd}} " +
					"{{ .FormattedDate}}",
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

// The loop of the windows runs once, ends with Stop, and does not run again after it.
func TestUsageEmitter_StartAndStop(t *testing.T) {
	t.Parallel()

	ledger := usage.NewLedger(nil)
	ticks := make(chan time.Time)
	emitter := events.NewUsageEmitter(&events.UsageEmitterConfig{
		Ledger: ledger, Collect: func(events.Event) bool { return true }, Ticks: ticks,
	})

	emitter.SetWindow(time.Minute)
	emitter.Start(t.Context())
	emitter.Start(t.Context())

	select {
	case ticks <- usageEpoch():
	case <-time.After(wait):
		require.FailNow(t, "the loop is not taking ticks")
	}

	emitter.Stop()
	emitter.Stop()

	assert.Positive(t, ledger.Stats().Drains, "the last window ended")

	emitter.Start(t.Context())

	select {
	case ticks <- usageEpoch():
		require.FailNow(t, "a loop runs after Stop")
	default:
	}
}

// A usage exporter with no template of its own writes the usage fields: the default CSV line of a usage record.
func TestRuntime_UsageDefaultCSV(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "u")
	rig := newUsageRuntime(t,
		"  usage: {kind: file, outputDir: "+dir+", format: csv, flushInterval: 1h, eventType: usage}\n", 0)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	set := rig.ledger.Retain("tenant", 1, slices.Values([]string{"a"}))

	rig.clk.Set(usageEpoch().Add(5 * time.Second))
	set.CountAll()
	set.CountAll()
	rig.endWindow(t, usageEpoch().Add(time.Minute))

	_, err := rig.runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	files, err := filepath.Glob(filepath.Join(dir, "*.csv"))
	require.NoError(t, err)
	require.Len(t, files, 1)

	content, err := os.ReadFile(files[0])
	require.NoError(t, err)

	assert.Equal(t, "usage;tenant;a;2;"+usageText(usageEpoch().Add(5*time.Second))+";"+usageText(usageEpoch())+";"+
		usageText(usageEpoch().Add(time.Minute))+"\n", string(content))
}

// Every kind of exporter takes eventType usage and builds with the default of its kind, except the one that has nothing
// to make of a count (OpenTelemetry: one span per evaluation); the entry keeps its event type, so the dispatcher sends
// it usage records only (TestRuntime_UsageRecords, TestRuntime_UsageExporterTakesNoFeatureEvent).
func TestBuilder_UsageEveryKind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		body    string
	}{
		{name: "file", body: "e: {kind: file, outputDir: /o, format: csv}"},
		{name: "webhook", body: "e: {kind: webhook, endpointUrl: {fromEnv: URL}}"},
		{name: "log", body: "e: {kind: log}"},
		{name: "googleStorage", body: "e: {kind: googleStorage, bucket: b, format: parquet}"},
		{name: "kafka", body: "e: {kind: kafka, kafka: {topic: t, addresses: ['a:9092']}}"},
		{name: "pubsub", body: "e: {kind: pubsub, projectId: p, topic: t}"},
		{name: "bigquery", body: "e: {kind: bigquery, projectId: p, datasetId: ds}"},
		{
			name: "azure",
			body: "e: {kind: azureBlobStorage, container: c, accountName: acc, accountKey: {fromEnv: KEY}}",
		},
		{name: "s3", body: "e: {kind: s3, connection: s3c, format: csv}"},
		{name: "kinesis", body: "e: {kind: kinesis, connection: kin}"},
		{name: "sqs", body: "e: {kind: sqs, connection: sqsc}"},
		{
			name: "redshift",
			body: "e: {kind: redshift, connection: rs, database: db, clusterIdentifier: cl, tableName: tb}",
		},
		{name: "opentelemetry", body: "e: {kind: opentelemetry}", wantErr: events.ErrUnsupportedEventType},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entry := strings.TrimSuffix(tt.body, "}") + ", eventType: usage}"

			cfg, opts := parse(t, "exporters:\n  "+entry+"\n")
			builder := events.Builder{Factory: connectionFactory(t, cfg, opts), Secrets: opts}
			defs, err := builder.Exporters(context.Background(), events.SpecsFrom(cfg))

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

// A usage exporter writes files named flag-usage-..., the feature ones keep flag-variation-..., and a name of the
// operator wins over both.
func TestBuilder_UsageFileName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantNamed string
		entry     bootstrap.Exporter
	}{
		{
			name: "file, usage",
			entry: bootstrap.Exporter{
				Kind: bootstrap.ExporterFile, OutputDir: "/o", EventType: events.EventTypeUsage,
			},
			wantNamed: exporter.DefaultUsageFilenameTemplate,
		},
		{
			name: "google storage, usage",
			entry: bootstrap.Exporter{
				Kind: bootstrap.ExporterGoogleStorage, Bucket: "b", EventType: events.EventTypeUsage,
			},
			wantNamed: exporter.DefaultUsageFilenameTemplate,
		},
		{
			name:      "file, feature events",
			entry:     bootstrap.Exporter{Kind: bootstrap.ExporterFile, OutputDir: "/o"},
			wantNamed: exporter.DefaultFilenameTemplate,
		},
		{
			name: "file, usage, name of the operator",
			entry: bootstrap.Exporter{
				Kind: bootstrap.ExporterFile, OutputDir: "/o", EventType: events.EventTypeUsage,
				Filename: "mine.{{ .Format}}",
			},
			wantNamed: "mine.{{ .Format}}",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			defs, err := events.Builder{}.Exporters(context.Background(), events.Specs{
				Exporters: map[string]bootstrap.Exporter{"e": tt.entry},
			})
			require.NoError(t, err)
			require.Len(t, defs, 1)

			switch built := defs[0].Inner.Reveal().(type) {
			case *fileexporter.Exporter:
				assert.Equal(t, tt.wantNamed, built.Filename)
			case *gcstorageexporter.Exporter:
				assert.Equal(t, tt.wantNamed, built.Filename)
			default:
				require.Failf(t, "unexpected exporter", "%T", built)
			}
		})
	}
}

// A queue that has room for one record a window serves every flag in turn: the record that was refused carries the
// start of its first window and goes first in the next one.
func TestUsageEmitter_Flush_RefusedRecordsGoFirst(t *testing.T) {
	t.Parallel()

	clk := newUsageClock()
	ledger := usage.NewLedger(clk.Now)
	ledger.SetEnabled(true)

	var served []string

	room := 1
	collect := func(event events.Event) bool {
		record, ok := event.(*exporter.UsageEvent)
		require.True(t, ok)

		if room == 0 {
			return false
		}

		room--

		served = append(served, record.Key)

		return true
	}

	emitter := events.NewUsageEmitter(&events.UsageEmitterConfig{Ledger: ledger, Collect: collect, Now: clk.Now})
	set := ledger.Retain("tenant", 2, slices.Values([]string{"a", "z"}))

	for window := 1; window <= 2; window++ {
		set.CountList([]string{"a", "z"})
		clk.Set(usageEpoch().Add(time.Duration(window) * time.Minute))

		room = 1

		emitter.Flush()
	}

	assert.Equal(t, []string{"a", "z"}, served, "z is not behind a again in the second window")
}

// A reload that removes the last exporter of usage records ends the open window first: the counts reach the exporter
// that leaves, once, with the window ending at the reload. The counts of the time with no such exporter are not
// counted, and an exporter that is added later starts a window of its own.
func TestRuntime_UsageWindowEndsWhenTheLastExporterLeaves(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	first, second, other := filepath.Join(root, "first"), filepath.Join(root, "second"), filepath.Join(root, "other")

	usageExporter := func(dir string) string {
		return "  usage: {kind: file, outputDir: " + dir + ", format: json, flushInterval: 1h, eventType: usage}\n"
	}
	rig := newUsageRuntime(t, usageExporter(first), 0)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	reload := func(exporters string) {
		cfg, _ := parseDoc(t, usageDoc+exporters, nil)
		_, err := rig.runtime.Reload(context.Background(), events.SpecsFrom(cfg))
		require.NoError(t, err)
	}

	set := rig.ledger.Retain("tenant", 2, slices.Values([]string{"a", "b"}))

	// counts of the first window, then a reload to an exporter of feature events only
	rig.clk.Set(usageEpoch().Add(5 * time.Second))
	set.CountAll()
	set.CountAll()
	set.Count("a")

	rig.clk.Set(usageEpoch().Add(10 * time.Second))
	reload("  features: {kind: file, outputDir: " + other + ", format: json, flushInterval: 1h}\n")

	end := usageEpoch().Add(10 * time.Second)

	assert.Equal(t, []map[string]any{
		usageDoc1("a", 3, usageEpoch().Add(5*time.Second), usageEpoch(), end),
		usageDoc1("b", 2, usageEpoch().Add(5*time.Second), usageEpoch(), end),
	}, usageLines(t, first), "the counts reached the exporter that left, with the window ended by the reload")
	assert.False(t, rig.ledger.Enabled())
	assert.Zero(t, rig.ledger.Stats().Pending)

	// answers served with no exporter of usage records are not counted
	rig.clk.Set(usageEpoch().Add(20 * time.Second))
	set.CountAll()

	// a new exporter starts a window at the reload and gets nothing from before it
	rig.clk.Set(usageEpoch().Add(30 * time.Second))
	reload(usageExporter(second))

	rig.clk.Set(usageEpoch().Add(40 * time.Second))
	set.Count("b")

	_, err := rig.runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Len(t, usageLines(t, first), 2, "nothing reached the first exporter twice")
	assert.Equal(t, []map[string]any{
		usageDoc1("b", 1, usageEpoch().Add(40*time.Second), usageEpoch().Add(30*time.Second),
			usageEpoch().Add(40*time.Second)),
	}, usageLines(t, second))
}

// A reload that replaces an exporter of usage records by another one does not end the window: its counts go to the
// new exporter, and the old one gets nothing.
func TestRuntime_UsageWindowContinuesWhenTheExporterIsReplaced(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	first, second := filepath.Join(root, "first"), filepath.Join(root, "second")

	usageExporter := func(dir string) string {
		return "  usage: {kind: file, outputDir: " + dir + ", format: json, flushInterval: 1h, eventType: usage}\n"
	}
	rig := newUsageRuntime(t, usageExporter(first), 0)
	require.NoError(t, rig.runtime.Start(context.Background(), nil))

	set := rig.ledger.Retain("tenant", 1, slices.Values([]string{"a"}))

	rig.clk.Set(usageEpoch().Add(5 * time.Second))
	set.Count("a")

	rig.clk.Set(usageEpoch().Add(10 * time.Second))

	cfg, _ := parseDoc(t, usageDoc+usageExporter(second), nil)
	_, err := rig.runtime.Reload(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	assert.Empty(t, usageLines(t, first))

	rig.clk.Set(usageEpoch().Add(20 * time.Second))

	_, err = rig.runtime.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Equal(t, []map[string]any{
		usageDoc1("a", 1, usageEpoch().Add(5*time.Second), usageEpoch(), usageEpoch().Add(20*time.Second)),
	}, usageLines(t, second))
}
