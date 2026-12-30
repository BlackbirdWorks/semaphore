//go:build docker

package ofrepconformance_test

import (
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// flushMs is how often a client that collects usage data sends it.
	flushMs = 500
	// exporterConfig is added to ../bootstrap.yaml: the evaluation events of the relay go to files the test reads.
	exporterConfig = "exporters:\n  features: {kind: file, outputDir: %q, format: json, flushInterval: 1s, " +
		"filename: \"{{ .Timestamp }}.{{ .Format }}\"}\n"
)

// featureEvent is the part of an exported evaluation event that the test compares.
type featureEvent struct {
	Value     any    `json:"value"`
	Kind      string `json:"kind"`
	Context   string `json:"contextKind"`
	UserKey   string `json:"userKey"`
	Key       string `json:"key"`
	Variation string `json:"variation"`
	Default   bool   `json:"default"`
}

// exportedEvents reads what the file exporter has written; a line it has not finished is left for the next read.
func exportedEvents(t require.TestingT, dir, userKey string) []featureEvent {
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	require.NoError(t, err)

	var events []featureEvent

	for _, file := range files {
		raw, readErr := os.ReadFile(file)
		require.NoError(t, readErr)

		for line := range strings.Lines(string(raw)) {
			var event featureEvent

			if !strings.HasSuffix(line, "\n") {
				continue
			}

			require.NoError(t, json.Unmarshal([]byte(line), &event, jsonkit.Lenient()), line)

			if event.UserKey == userKey {
				events = append(events, event)
			}
		}
	}

	return events
}

// evaluationEventFeature evaluates once and finds the evaluation in what the exporter of the relay wrote: the relay
// records the evaluations it answers itself, and takes those a client evaluated from the client.
func evaluationEventFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	config := r.config(r.key, map[string]any{targetingKey: r.set})
	if r.client.collectsData() {
		config.Options.DisableDataCollection, config.Options.DataFlushIntervalMs = false, flushMs
	}

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, config))

	got := r.evaluate(ctx, t, sdk, evaluationRequest{
		FlagKey: stringFlag, Type: typeString, Default: []byte(`"fallback"`),
		Context: map[string]any{targetingKey: r.set},
	})
	require.Equal(t, helloValue, got.Value, got.ErrorMessage)

	want := featureEvent{
		Value:     helloValue,
		Kind:      "feature",
		Context:   "user",
		UserKey:   r.set,
		Key:       stringFlag,
		Variation: helloValue,
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Contains(c, exportedEvents(c, r.exported, r.set), want)
	}, rowTimeout/2, changeCheck)
}
