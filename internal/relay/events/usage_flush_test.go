package events_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
)

// The end of a usage window writes the usage records it queued: they do not wait for the next flush of the exporter,
// whose own timer has the same length as the window and is not in step with it. An exporter with a longer flush
// interval than the window keeps its own.
func TestRuntime_UsageWindowFlush(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// intervals are the flush intervals of the usage exporters, by name.
		intervals map[string]string
		// wantAtWindowEnd is the number of records each exporter wrote when the window ended.
		wantAtWindowEnd map[string]int
		name            string
	}{
		{
			name:            "the exporter's own flush is later than the window end",
			intervals:       map[string]string{"counts": "1h"},
			wantAtWindowEnd: map[string]int{"counts": 2},
		},
		{
			name:            "two exporters with the interval of the window",
			intervals:       map[string]string{"first": "1h", "second": "1h"},
			wantAtWindowEnd: map[string]int{"first": 2, "second": 2},
		},
		{
			name:            "an exporter with a longer interval than the window batches by its own",
			intervals:       map[string]string{"often": "1h", "rarely": "2h"},
			wantAtWindowEnd: map[string]int{"often": 2, "rarely": 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			doc := strings.Builder{}

			for name, interval := range tt.intervals {
				fmt.Fprintf(
					&doc,
					"  %s: {kind: file, outputDir: %s, format: json, eventType: usage, flushInterval: %s}\n",
					name,
					filepath.Join(root, name),
					interval,
				)
			}

			run := newUsageRuntime(t, doc.String(), 0)
			require.NoError(t, run.runtime.Start(context.Background(), nil))

			t.Cleanup(func() {
				_, err := run.runtime.Shutdown(context.Background())
				assert.NoError(t, err)
			})

			run.ledger.Retain(usageTenant, 2, slices.Values([]string{"a", "b"})).CountList([]string{"a", "b"})
			run.endWindow(t, usageEpoch().Add(time.Hour))

			wantExported := map[string]uint64{}
			for name, want := range tt.wantAtWindowEnd {
				wantExported[name] = uint64(want)
			}

			assert.EventuallyWithT(t, func(collect *assert.CollectT) {
				got := map[string]uint64{}
				for _, status := range run.runtime.Status().Exporters {
					got[status.Name] = status.Exported
				}

				assert.Equal(collect, wantExported, got)
			}, wait, time.Millisecond)

			for name, want := range tt.wantAtWindowEnd {
				assert.Len(t, usageLines(t, filepath.Join(root, name)), want, name)
			}
		})
	}
}

// A window that ends tells the length that the running loop has, not one that was set since: the exporters that are
// asked to write are those whose interval is at most the real window.
func TestUsageEmitterConfig_Queued(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		later time.Duration
		want  time.Duration
	}{
		{name: "the length is as at the start", later: time.Hour, want: time.Hour},
		{name: "a longer length is set on a running emitter", later: 2 * time.Hour, want: time.Hour},
		{name: "a shorter length is set on a running emitter", later: time.Second, want: time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ledger := usage.NewLedger(nil)
			told := make(chan time.Duration, 1)
			ticks := make(chan time.Time)
			emitter := events.NewUsageEmitter(&events.UsageEmitterConfig{
				Ledger: ledger, Ticks: ticks,
				Collect: func(events.Event) bool { return true },
				Queued:  func(window time.Duration) { told <- window },
			})
			emitter.SetWindow(time.Hour)
			emitter.Start(context.Background())
			emitter.SetWindow(tt.later)

			ledger.Retain(usageTenant, 1, slices.Values([]string{"a"})).CountList([]string{"a"})

			ticks <- usageEpoch()

			assert.Equal(t, tt.want, <-told)
			emitter.Stop()
		})
	}
}
