package events_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/exporter"
)

const (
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

			require.NoError(tb, json.Unmarshal(scan.Bytes(), &doc))

			out = append(out, doc)
		}
	}

	return out
}

// keysOf returns the key field of the documents.
func keysOf(docs []map[string]any) []string {
	out := make([]string, 0, len(docs))

	for _, doc := range docs {
		key, _ := doc[keyField].(string)

		out = append(out, key)
	}

	return out
}

// TestRuntime_TrackingEvents checks that an exporter of eventType tracking gets the tracking events and nothing else,
// and that an exporter without an event type gets the feature events and no tracking event.
func TestRuntime_TrackingEvents(t *testing.T) {
	t.Parallel()

	feature := &exporter.FeatureEvent{Kind: "feature", Key: featureKey, UserKey: "u1"}
	tracking := &exporter.TrackingEvent{
		Kind: "tracking", ContextKind: "user", UserKey: "u2", CreationDate: 1618909178, Key: trackingKey,
		EvaluationContext: map[string]any{"targetingKey": "u2"},
		TrackingDetails:   map[string]any{"value": 99.77, "currencyCode": "USD"},
	}

	tests := []struct {
		name         string
		exporters    string
		wantFeatures []string
		wantTracking []string
	}{
		{
			name: "one exporter of each type",
			exporters: "  features: {kind: file, outputDir: %FEATURES%, format: json, flushInterval: 1h}\n" +
				"  tracked: {kind: file, outputDir: %TRACKING%, format: json, flushInterval: 1h, eventType: tracking}\n",
			wantFeatures: []string{featureKey},
			wantTracking: []string{trackingKey},
		},
		{
			name: "an explicit feature type",
			exporters: "  features: {kind: file, outputDir: %FEATURES%, format: json, flushInterval: 1h, eventType: feature}\n" +
				"  tracked: {kind: file, outputDir: %TRACKING%, format: json, flushInterval: 1h, eventType: tracking}\n",
			wantFeatures: []string{featureKey},
			wantTracking: []string{trackingKey},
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
			require.True(t, relay.Collect(tracking))

			_, err = relay.Shutdown(bounded(t))
			require.NoError(t, err)

			gotFeatures := keysOf(lines(t, featuresDir))
			gotTracking := lines(t, trackingDir)
			names := keysOf(gotTracking)

			assert.Equal(t, tt.wantFeatures, gotFeatures)
			assert.Equal(t, tt.wantTracking, names)

			if len(gotTracking) == 1 {
				assert.Equal(t, map[string]any{
					labelKind: "tracking", "contextKind": "user", "userKey": "u2", "creationDate": float64(1618909178),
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
