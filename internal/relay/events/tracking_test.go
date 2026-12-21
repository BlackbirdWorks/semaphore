package events_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	contextUser = "user"
	featureKey  = "flag-1"
	trackingKey = "clicked-checkout"
	keyField    = "key"
)

// lines returns the JSON documents written to the files of dir.
func lines(tb testing.TB, dir string) []map[string]any {
	tb.Helper()

	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	require.NoError(tb, err)

	out := []map[string]any{}

	for _, name := range files {
		raw, readErr := os.ReadFile(name)
		require.NoError(tb, readErr)

		scan := bufio.NewScanner(bytes.NewReader(raw))
		for scan.Scan() {
			var doc map[string]any

			require.NoError(tb, json.Unmarshal(scan.Bytes(), &doc, jsonkit.Lenient()))

			out = append(out, doc)
		}
	}

	return out
}

// keysOf returns the key field of the documents.
func keysOf(docs []map[string]any) []string {
	out := make([]string, 0, len(docs))

	for _, doc := range docs {
		//nolint:errcheck // optional type assertion in test fake or helper
		key, _ := doc[keyField].(string)

		out = append(out, key)
	}

	return out
}

// TestRuntime_TrackingEvents checks that an exporter of eventType tracking gets the tracking events and nothing else,
// and that an exporter without an event type gets the feature events and no tracking event.
func TestRuntime_TrackingEvents(t *testing.T) {
	t.Parallel()

	feature := &exporter.FeatureEvent{
		Kind:         events.EventTypeFeature,
		Key:          featureKey,
		UserKey:      "u1",
		ContextKind:  "",
		CreationDate: 0,
		Variation:    "",
		Value:        nil,
		Default:      false,
		Version:      "",
		Source:       "",
		Metadata:     nil,
	}
	tracking := &exporter.TrackingEvent{
		Kind:              events.EventTypeTracking,
		ContextKind:       contextUser,
		UserKey:           "u2",
		CreationDate:      1618909178,
		Key:               trackingKey,
		EvaluationContext: map[string]any{"targetingKey": "u2"},
		TrackingDetails:   map[string]any{"value": 99.77, "currencyCode": "USD"},
	}

	tests := []struct {
		name         string
		exporters    string
		wantFeatures []string
		wantTracking []string
		// wantTrackingQueued: with no exporter of its type, a tracking event is not even queued
		wantTrackingQueued bool
	}{
		{
			name: "one exporter of each type",
			exporters: "  features: {kind: file, outputDir: %FEATURES%, format: json, flushInterval: 1h}\n" +
				"  tracked: {kind: file, outputDir: %TRACKING%, format: json, flushInterval: 1h, eventType: tracking}\n",
			wantFeatures: []string{featureKey},
			wantTracking: []string{trackingKey}, wantTrackingQueued: true,
		},
		{
			name: "an explicit feature type",
			exporters: "  features: {kind: file, outputDir: %FEATURES%, format: json, flushInterval: 1h, eventType: feature}\n" +
				"  tracked: {kind: file, outputDir: %TRACKING%, format: json, flushInterval: 1h, eventType: tracking}\n",
			wantFeatures:       []string{featureKey},
			wantTracking:       []string{trackingKey},
			wantTrackingQueued: true,
		},
		{
			name:         "no tracking exporter drops the tracking events",
			exporters:    "  features: {kind: file, outputDir: %FEATURES%, format: json, flushInterval: 1h}\n",
			wantFeatures: []string{featureKey},
			wantTracking: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := t.TempDir()
			featuresDir, trackingDir := filepath.Join(base, "features"), filepath.Join(base, "tracking")
			doc := "version: 2\nexporters:\n" + strings.NewReplacer("%FEATURES%", featuresDir, "%TRACKING%", trackingDir).
				Replace(tt.exporters)

			cfg, opts := parseDoc(t, doc, nil)
			relay := newRuntime(t, &events.RuntimeConfig{Builder: events.Builder{Secrets: opts}})
			require.NoError(t, relay.Start(context.Background(), nil))

			_, err := relay.Reload(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)

			require.True(t, relay.Collect(feature))
			assert.Equal(t, tt.wantTrackingQueued, relay.Collect(tracking))

			_, err = relay.Shutdown(bounded(t))
			require.NoError(t, err)

			gotFeatures := keysOf(lines(t, featuresDir))
			gotTracking := lines(t, trackingDir)
			names := keysOf(gotTracking)

			assert.Equal(t, tt.wantFeatures, gotFeatures)
			assert.Equal(t, tt.wantTracking, names)

			if len(gotTracking) == 1 {
				assert.Equal(t, map[string]any{
					labelKind:           events.EventTypeTracking,
					"contextKind":       "user",
					"userKey":           "u2",
					"creationDate":      float64(1618909178),
					"key":               trackingKey,
					"evaluationContext": map[string]any{"targetingKey": "u2"},
					"trackingEventDetails": map[string]any{
						"value": 99.77, "currencyCode": "USD",
					},
				}, gotTracking[0])
			}
		})
	}
}

// TestDispatcher_EventsWithoutExporterTakeNoPlace checks that an event whose type has no exporter takes no place in the
// shared queue and is not counted as accepted: a flood of tracking events with feature exporters only never makes a
// feature event drop as queue full, and the other way round. The dispatcher is not started, so the queue only fills.
func TestDispatcher_EventsWithoutExporterTakeNoPlace(t *testing.T) {
	t.Parallel()

	const queue = 2

	tests := []struct {
		name       string
		eventType  string
		flood      func() events.Event
		wantTaken  func() events.Event
		wantResult []bool
	}{
		{
			name: "tracking flood, feature exporter", eventType: events.EventTypeFeature,
			flood: func() events.Event {
				return &exporter.TrackingEvent{
					Key:               "t",
					Kind:              "",
					ContextKind:       "",
					UserKey:           "",
					CreationDate:      0,
					EvaluationContext: nil,
					TrackingDetails:   nil,
				}
			},
			wantTaken: func() events.Event {
				return &exporter.FeatureEvent{
					Key:          "f",
					Kind:         "",
					ContextKind:  "",
					UserKey:      "",
					CreationDate: 0,
					Variation:    "",
					Value:        nil,
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				}
			},
			wantResult: []bool{true, true, false},
		},
		{
			name: "feature flood, tracking exporter", eventType: events.EventTypeTracking,
			flood: func() events.Event {
				return &exporter.FeatureEvent{
					Key:          "f",
					Kind:         "",
					ContextKind:  "",
					UserKey:      "",
					CreationDate: 0,
					Variation:    "",
					Value:        nil,
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				}
			},
			wantTaken: func() events.Event {
				return &exporter.TrackingEvent{
					Key:               "t",
					Kind:              "",
					ContextKind:       "",
					UserKey:           "",
					CreationDate:      0,
					EvaluationContext: nil,
					TrackingDetails:   nil,
				}
			},
			wantResult: []bool{true, true, false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disp := newDispatcher(t, &events.DispatcherConfig{QueueSize: queue})

			def := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: &nopExporter{},
				Closer:   nil,
				Config: exporter.Config{
					FlushInterval:    time.Hour,
					Exporter:         nil,
					Now:              nil,
					MaxEventInMemory: 0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			def.EventType = tt.eventType

			_, err := disp.Apply(context.Background(), []events.ExporterDef{def})
			require.NoError(t, err)

			for range 100 {
				assert.False(t, disp.Collect(tt.flood()))
			}

			status := disp.Status()
			assert.Equal(t, uint64(0), status.Queue.Accepted)
			assert.Equal(t, uint64(0), status.Queue.Dropped.QueueFull)

			got := make([]bool, 0, len(tt.wantResult))
			for range len(tt.wantResult) {
				got = append(got, disp.Collect(tt.wantTaken()))
			}

			assert.Equal(t, tt.wantResult, got)
			assert.Equal(t, uint64(queue), disp.Status().Queue.Accepted)
			assert.Equal(t, uint64(1), disp.Status().Queue.Dropped.QueueFull)
		})
	}
}

// TestRuntime_DefaultTemplatesFitTheEventType checks that the default CSV template of a file exporter and the default
// log format of a log exporter format the events of the type of the exporter: a tracking exporter with no template
// writes a line per tracking event, a feature exporter keeps its defaults.
func TestRuntime_DefaultTemplatesFitTheEventType(t *testing.T) {
	t.Parallel()

	feature := &exporter.FeatureEvent{
		Kind:         events.EventTypeFeature,
		ContextKind:  contextUser,
		UserKey:      "u1",
		CreationDate: 1618909178,
		Key:          featureKey,
		Variation:    "on",
		Value:        true,
		Source:       "SERVER",
		Default:      false,
		Version:      "",
		Metadata:     nil,
	}
	tracking := &exporter.TrackingEvent{
		Kind:              events.EventTypeTracking,
		ContextKind:       contextUser,
		UserKey:           "u2",
		CreationDate:      1618909178,
		Key:               trackingKey,
		EvaluationContext: nil,
		TrackingDetails:   nil,
	}

	tests := []struct {
		name      string
		eventType string
		event     events.Event
		wantCSV   string
		wantLog   string
	}{
		{
			name: "feature", eventType: events.EventTypeFeature, event: feature,
			wantCSV: "feature;user;u1;1618909178;flag-1;on;true;false;SERVER\n",
			wantLog: "user=\"u1\", flag=\"flag-1\", value=\"true\"",
		},
		{
			name: "tracking", eventType: events.EventTypeTracking, event: tracking,
			wantCSV: "tracking;user;u2;1618909178;clicked-checkout\n",
			wantLog: "user=\"u2\", event=\"clicked-checkout\"",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			doc := "version: 2\nexporters:\n  csv: {kind: file, outputDir: " + dir + ", format: csv, eventType: " +
				tt.eventType + ", flushInterval: 1h}\n  logged: {kind: log, eventType: " + tt.eventType + "}\n"
			doc = strings.ReplaceAll(doc, "\\\n", "\n")

			cfg, opts := parseDoc(t, doc, nil)
			rec, lines := newLogRecorder()
			relay := newRuntime(t, &events.RuntimeConfig{
				Builder: events.Builder{Secrets: opts}, Logger: slog.New(rec),
			})
			require.NoError(t, relay.Start(context.Background(), nil))

			_, err := relay.Reload(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.True(t, relay.Collect(tt.event))

			_, err = relay.Shutdown(bounded(t))
			require.NoError(t, err)

			files, err := filepath.Glob(filepath.Join(dir, "*.csv"))
			require.NoError(t, err)
			require.Len(t, files, 1)

			raw, err := os.ReadFile(files[0])
			require.NoError(t, err)
			assert.Equal(t, tt.wantCSV, string(raw))

			found := false

			for _, line := range lines() {
				found = found || strings.Contains(line, tt.wantLog)
			}

			assert.True(t, found, "no log line with %s in %v", tt.wantLog, lines())
		})
	}
}
