package loadtest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/loadtest/internal/latency"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const mib = 1 << 20

var errBoom = errors.New("boom")

func samples(heap []uint64, gor []int) []loadtest.Sample {
	out := make([]loadtest.Sample, len(heap))
	for i := range heap {
		out[i] = loadtest.Sample{HeapInuse: heap[i], Goroutines: gor[i]}
	}

	return out
}

// sawtooth returns warm flat samples followed by n samples alternating between 100 and 10 MiB.
func sawtooth(warm, n int) []uint64 {
	out := slices.Repeat([]uint64{10 * mib}, warm)
	for i := range n {
		out = append(out, uint64(10+90*(i%2))*mib)
	}

	return out
}

func TestJudge(t *testing.T) {
	t.Parallel()

	flatG := []int{10, 10, 10, 10, 10, 10, 10, 10}

	tests := []struct {
		name       string
		wantReason string
		heap       []uint64
		gor        []int
		warmup     int
		minGrowth  uint64
		wantPass   bool
	}{
		{
			name:     "stable",
			heap:     []uint64{50 * mib, 50 * mib, 50 * mib, 50 * mib, 50 * mib, 50 * mib, 50 * mib, 50 * mib},
			gor:      flatG,
			wantPass: true,
		},
		{
			name:       "heap leak",
			heap:       []uint64{50 * mib, 50 * mib, 100 * mib, 150 * mib, 200 * mib, 300 * mib, 400 * mib, 500 * mib},
			gor:        flatG,
			minGrowth:  1,
			wantReason: "median HeapInuse grows",
		},
		{
			// the events wait for their flush: the heap of a healthy exporter oscillates, its median does not move
			name:     "bounded sawtooth",
			heap:     sawtooth(2, 12),
			gor:      slices.Repeat([]int{10}, 14),
			warmup:   2,
			wantPass: true,
		},
		{
			name:     "small heap growth under the absolute allowance",
			heap:     []uint64{1 * mib, 1 * mib, 1 * mib, 1 * mib, 1 * mib, 5 * mib, 5 * mib, 5 * mib},
			gor:      flatG,
			wantPass: true,
		},
		{
			name:       "goroutine growth during the measured window",
			heap:       slices.Repeat([]uint64{10 * mib}, 8),
			gor:        []int{10, 10, 10, 10, 10, 10, 10, 200},
			wantReason: "goroutines grow from 10 to 200",
		},
		{
			// growth between the last warm-up sample and the first measured one must not be hidden
			name:       "goroutine jump right after the warm-up",
			heap:       slices.Repeat([]uint64{10 * mib}, 8),
			gor:        []int{10, 10, 500, 500, 500, 500, 500, 500},
			wantReason: "goroutines grow from 10 to 500",
		},
		{
			name:       "not enough samples",
			heap:       []uint64{10 * mib, 10 * mib, 10 * mib},
			gor:        []int{1, 1, 1},
			wantReason: "insufficient samples",
		},
		{
			name:     "explicit warm-up",
			heap:     slices.Repeat([]uint64{10 * mib}, 6),
			gor:      []int{10, 10, 10, 10, 10, 10},
			warmup:   3,
			wantPass: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := loadtest.Options{
				WarmupIntervals: tt.warmup, HeapTolerance: 0.25, HeapMinGrowthBytes: 32 << 20, GoroutineSlack: 64,
			}
			if tt.minGrowth != 0 {
				opts.HeapMinGrowthBytes = tt.minGrowth
			}

			r := &loadtest.Report{Samples: samples(tt.heap, tt.gor)}
			loadtest.Judge(r, &opts)
			assert.Equal(t, tt.wantPass, r.Pass, "reasons: %v", r.Reasons)

			if tt.wantReason != "" {
				require.Len(t, r.Reasons, 1)
				assert.Contains(t, r.Reasons[0], tt.wantReason)
			}
		})
	}
}

func TestJudge_EvaluationErrorsFail(t *testing.T) {
	t.Parallel()

	r := &loadtest.Report{
		Samples: samples([]uint64{1, 1, 1, 1, 1, 1}, []int{10, 10, 10, 10, 10, 10}), TotalEval: 100, TotalErr: 7,
	}
	loadtest.Judge(r, &loadtest.Options{HeapTolerance: 0.25, HeapMinGrowthBytes: 1 << 30, GoroutineSlack: 64})
	assert.False(t, r.Pass)
	require.Len(t, r.Reasons, 1)
	assert.Contains(t, r.Reasons[0], "7 of 100 evaluations failed")
}

func TestParseExporterMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in      string
		want    loadtest.ExporterMode
		wantErr bool
	}{
		{"discard", loadtest.ExporterDiscard, false},
		{"slow", loadtest.ExporterSlow, false},
		{"failing", loadtest.ExporterFailing, false},
		{"", "", true},
		{"flaky", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			t.Parallel()

			got, err := loadtest.ParseExporterMode(tt.in)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	events := make([]exporter.ExportableEvent, 3)

	tests := []struct {
		name         string
		mode         loadtest.ExporterMode
		wantErr      bool
		wantBatches  int64
		wantEvents   int64
		wantFailures int64
	}{
		{"discard", loadtest.ExporterDiscard, false, 1, 3, 0},
		{"slow", loadtest.ExporterSlow, false, 1, 3, 0},
		{"failing", loadtest.ExporterFailing, true, 0, 0, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := loadtest.NewExporter(tt.mode)
			exp.Delay = time.Millisecond
			assert.True(t, exp.IsBulk())
			err := exp.Export(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), events)
			assert.Equal(t, tt.wantErr, err != nil)
			assert.Equal(t, tt.wantBatches, exp.Batches.Load())
			assert.Equal(t, tt.wantEvents, exp.Events.Load())
			assert.Equal(t, tt.wantFailures, exp.Failures.Load())
		})
	}

	t.Run("slow honours cancellation", func(t *testing.T) {
		t.Parallel()

		e := loadtest.NewExporter(loadtest.ExporterSlow)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, e.Export(logctx.With(ctx, slog.New(slog.DiscardHandler)), events), context.Canceled)
		assert.Zero(t, e.Batches.Load())
	})
}

// fakeTarget evaluates instantly; every failEv-th evaluation fails (0 = never). milestone gets a value each time
// the number of evaluations reaches a multiple of 100, so that a test knows that the workers are at it.
type fakeTarget struct {
	loadtest.OneFlagPerCall

	milestone chan struct{}
	evals     atomic.Int64
	failEv    int
	closed    atomic.Bool
}

func newFakeTarget(failEv int) *fakeTarget {
	return &fakeTarget{failEv: failEv, milestone: make(chan struct{}, 1)}
}

func (f *fakeTarget) Eval(_, _ int) error {
	count := f.evals.Add(1)
	if count%100 == 0 {
		select {
		case f.milestone <- struct{}{}:
		default:
		}
	}

	if f.failEv > 0 && count%int64(f.failEv) == 0 {
		return errBoom
	}

	return nil
}
func (f *fakeTarget) Extra() map[string]int64 { return map[string]int64{"evals": f.evals.Load()} }
func (f *fakeTarget) Close()                  { f.closed.Store(true) }

// weightedTarget is a target whose call evaluates n flags.
type weightedTarget struct {
	*fakeTarget

	n int
}

func (w weightedTarget) FlagsPerCall() int { return w.n }

// runSampled runs the target with exactly count samples: the workers are let evaluate between the ticks.
func runSampled(
	t *testing.T, target loadtest.Target, milestone <-chan struct{}, opts *loadtest.Options, count int, out io.Writer,
) loadtest.Report {
	t.Helper()

	ticks := make(chan time.Time)
	given := *opts
	given.Ticks = ticks
	given.Duration = time.Hour

	done := make(chan loadtest.Report, 1)

	go func() { done <- loadtest.Run(t.Context(), target, &given, out) }()

	for range count {
		<-milestone

		ticks <- time.Now()
	}

	close(ticks)

	return <-done
}

func TestRun_CountsEvaluationsAndErrors(t *testing.T) {
	t.Parallel()

	const warmup = 2

	target := newFakeTarget(4)

	var out bytes.Buffer

	rep := runSampled(t, target, target.milestone, &loadtest.Options{
		Name: "fake", Interval: 50 * time.Millisecond, Workers: 2, WarmupIntervals: warmup,
		HeapMinGrowthBytes: 1 << 30,
	}, 5, &out)

	assert.Equal(t, target.evals.Load(), rep.TotalEval)
	assert.Equal(t, rep.TotalEval/4, rep.TotalErr, "every fourth evaluation failed")
	assert.False(t, rep.Pass, "evaluation errors fail the verdict")
	assert.Len(t, rep.Samples, 5)
	assert.Equal(t, rep.TotalEval, rep.Extra["evals"])
	assert.Contains(t, out.String(), "goroutines")
	assert.Equal(t, len(rep.Samples)-warmup, rep.Window.Samples, "the window covers the samples after the warm-up")
	assert.Positive(t, rep.Window.CallsPerSec)
	assert.Equal(t, 1, rep.Window.FlagsPerCall)
	assert.Positive(t, rep.Window.P50)
	assert.GreaterOrEqual(t, rep.Window.P99, rep.Window.P50)

	var sum bytes.Buffer
	rep.Summary(&sum)
	assert.Contains(t, sum.String(), "fake")
	assert.Contains(t, sum.String(), "target counters: evals=")
}

func TestRun_StopsWhenContextIsCancelled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	target := newFakeTarget(0)

	done := make(chan loadtest.Report, 1)

	go func() {
		done <- loadtest.Run(ctx, target, &loadtest.Options{
			Duration: time.Hour, Ticks: make(chan time.Time), Workers: 2,
		}, nil)
	}()

	<-target.milestone
	cancel()

	rep := <-done
	assert.False(t, rep.Pass, "no measured sample: no verdict")
	assert.Positive(t, rep.TotalEval)
}

// sampleLines is a writer that signals each line that Run writes: the header and one line per sample.
type sampleLines struct {
	lines chan struct{}
}

func (w sampleLines) Write(p []byte) (int, error) {
	for range bytes.Count(p, []byte("\n")) {
		w.lines <- struct{}{}
	}

	return len(p), nil
}

// TestRun_SamplesOnItsOwnTimer: without Ticks the run takes a sample every Interval on a timer; the run here ends
// when the context does, once the first sample was written.
func TestRun_SamplesOnItsOwnTimer(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	lines := sampleLines{lines: make(chan struct{}, 64)}
	done := make(chan loadtest.Report, 1)

	go func() {
		done <- loadtest.Run(ctx, newFakeTarget(0), &loadtest.Options{
			Duration: time.Hour, Interval: time.Millisecond, Workers: 1,
		}, lines)
	}()

	<-lines.lines // the header
	<-lines.lines // the first sample
	cancel()

	rep := <-done
	assert.NotEmpty(t, rep.Samples)
	assert.Positive(t, rep.TotalEval)
}

// TestRun_AbortsOnHeapCap: the watchdog reads the heap at each of its ticks; the cap is below any heap, so the
// first tick ends the run.
func TestRun_AbortsOnHeapCap(t *testing.T) {
	t.Parallel()

	heapTicks := make(chan time.Time, 1)
	heapTicks <- time.Time{}

	rep := loadtest.Run(t.Context(), newFakeTarget(0), &loadtest.Options{
		Duration: time.Hour, Ticks: make(chan time.Time), HeapTicks: heapTicks, Workers: 1, MaxHeapBytes: 1,
	}, nil)
	assert.False(t, rep.Pass)

	var found bool
	for _, r := range rep.Reasons {
		found = found || strings.Contains(r, "safety cap")
	}

	assert.True(t, found, "reasons: %v", rep.Reasons)
}

func TestFlagKeyAndYAML(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "rule-bool-track", loadtest.FlagKey("rule", "bool", true))
	assert.Equal(t, "rule-bool-notrack", loadtest.FlagKey("rule", "bool", false))

	y := loadtest.FlagsYAML()

	for _, s := range loadtest.Scenarios() {
		for _, ty := range loadtest.Types() {
			assert.Contains(t, y, loadtest.FlagKey(s, ty, true)+":")
		}
	}
}

func TestLibraryTarget(t *testing.T) {
	t.Parallel()

	libTarget, err := loadtest.NewLibraryTarget(t.Context(), loadtest.LibraryOptions{
		FlagKey: "rule-bool-track", ExporterMode: loadtest.ExporterDiscard, FlushInterval: 20 * time.Millisecond,
	})
	require.NoError(t, err)

	defer libTarget.Close()

	for i := range 50 {
		require.NoError(t, libTarget.Eval(0, i))
	}

	require.Eventually(
		t,
		func() bool { return libTarget.Extra()["exported_events"] > 0 },
		5*time.Second,
		20*time.Millisecond,
	)
	assert.Contains(t, libTarget.Extra(), "dropped_events")
}

// TestRun_Window: the window of a run covers the samples after the warm-up (the number asked for, or a fifth of
// the samples and at least two) and reports the flags one call evaluates (one unless the target says more, at
// least one).
func TestRun_Window(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		weight       int
		warmup       int
		samples      int
		wantWindow   int
		wantPerCall  int
		wantWeighted bool
	}{
		{name: "at least two warm-up samples", samples: 5, wantWindow: 3, wantPerCall: 1},
		{name: "a fifth of the samples", samples: 30, wantWindow: 24, wantPerCall: 1},
		{name: "an explicit warm-up wins", samples: 30, warmup: 4, wantWindow: 26, wantPerCall: 1},
		{name: "a weighted target", samples: 5, weight: 12, wantWeighted: true, wantWindow: 3, wantPerCall: 12},
		{name: "a weight below one counts as one", samples: 5, wantWeighted: true, wantWindow: 3, wantPerCall: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := newFakeTarget(0)

			var target loadtest.Target = base
			if tt.wantWeighted {
				target = weightedTarget{fakeTarget: base, n: tt.weight}
			}

			rep := runSampled(t, target, base.milestone,
				&loadtest.Options{WarmupIntervals: tt.warmup, HeapMinGrowthBytes: 1 << 30}, tt.samples, nil)

			assert.Len(t, rep.Samples, tt.samples)
			assert.Equal(t, tt.wantWindow, rep.Window.Samples)
			assert.Equal(t, tt.wantPerCall, rep.Window.FlagsPerCall)
		})
	}
}

func TestSummarize(t *testing.T) {
	t.Parallel()

	hist := func(durations ...time.Duration) []int64 {
		h := make([]int64, latency.Buckets)
		for _, d := range durations {
			h[latency.Bucket(d.Nanoseconds())]++
		}

		return h
	}
	microsec := time.Microsecond
	samples := []loadtest.Sample{
		{EvalsPerSec: 1, Errors: 100}, // warm-up, ignored
		{EvalsPerSec: 1000, Errors: 1},
		{EvalsPerSec: 3000, Errors: 2},
	}
	hists := [][]int64{
		hist(time.Second), // warm-up, ignored
		hist(100*microsec, 100*microsec, 100*microsec, 100*microsec),
		hist(
			100*microsec, 100*microsec, 100*microsec, 100*microsec, 100*microsec,
			100*microsec, 100*microsec, 100*microsec, 100*microsec, 10*time.Millisecond,
		),
	}

	w := loadtest.Summarize(samples, hists, 1, 25)
	assert.Equal(t, 2, w.Samples)
	assert.InDelta(t, 2000, w.CallsPerSec, 1e-9)
	assert.InDelta(t, 50000, w.FlagsPerSec, 1e-9)
	assert.Equal(t, 25, w.FlagsPerCall)
	assert.Equal(t, int64(3), w.Errors, "the warm-up errors are not counted")
	assert.Less(t, w.P50, time.Millisecond)
	assert.GreaterOrEqual(t, w.P50, 100*microsec)
	assert.GreaterOrEqual(t, w.P99, 10*time.Millisecond, "the slow call shows in the tail")
	assert.LessOrEqual(t, w.P95, w.P99)
	assert.Less(t, w.P99, time.Second, "the warm-up latency is not counted")

	assert.Equal(t, loadtest.Window{}, loadtest.Summarize(samples, hists, 3, 1), "no sample after the warm-up")
}

func TestReport_Summary(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	(&loadtest.Report{Name: "x", Pass: true, Window: loadtest.Window{
		Samples: 4, CallsPerSec: 100, FlagsPerCall: 3, FlagsPerSec: 300, Errors: 2,
		P50: 100 * time.Microsecond, P95: 200 * time.Microsecond, P99: 300 * time.Microsecond,
	}}).Summary(&buf)
	out := buf.String()
	assert.Contains(t, out, "100 calls/s, 300 flags/s (3 per call)")
	assert.Contains(t, out, "2 errors")
	assert.Contains(t, out, "p95 200.0us")

	buf.Reset()
	(&loadtest.Report{Name: "y", Pass: true}).Summary(&buf)
	assert.NotContains(t, buf.String(), "window (")
}
