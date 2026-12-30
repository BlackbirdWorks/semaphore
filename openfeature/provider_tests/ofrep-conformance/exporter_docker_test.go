//go:build docker

package ofrepconformance_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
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
		"filename: \"{{ .Timestamp }}.{{ .Format }}\"}\n" +
		"  tracked: {kind: file, outputDir: %q, format: json, flushInterval: 1s, eventType: tracking, " +
		"filename: \"{{ .Timestamp }}.{{ .Format }}\"}\n"
	featuresDir = "features"
	trackingDir = "tracking"
	// planFlag has variation names that differ from their values.
	planFlag = "plan_flag"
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

// trackedEvent is an exported tracking event.
type trackedEvent struct {
	EvaluationContext    map[string]any `json:"evaluationContext"`
	TrackingEventDetails map[string]any `json:"trackingEventDetails"`
	Kind                 string         `json:"kind"`
	ContextKind          string         `json:"contextKind"`
	UserKey              string         `json:"userKey"`
	Key                  string         `json:"key"`
	CreationDate         int64          `json:"creationDate,omitzero"`
}

// exportedLines reads what a file exporter has written; a line it has not finished is left for the next read.
func exportedLines(t require.TestingT, dir string) [][]byte {
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	require.NoError(t, err)

	var lines [][]byte

	for _, file := range files {
		raw, readErr := os.ReadFile(file)
		require.NoError(t, readErr)

		for line := range strings.Lines(string(raw)) {
			if strings.HasSuffix(line, "\n") {
				lines = append(lines, []byte(line))
			}
		}
	}

	return lines
}

func exportedEvents[E any](t require.TestingT, dir string, keep func(*E) bool) []E {
	var events []E

	for _, line := range exportedLines(t, dir) {
		var event E

		require.NoError(t, json.Unmarshal(line, &event, jsonkit.Lenient()), "%s", line)

		if keep(&event) {
			events = append(events, event)
		}
	}

	return events
}

// wantTracked is what each provider sends of one tracking call: the Go provider leaves the targeting key out of the
// context, and only the JavaScript providers send the numeric value of the details.
func wantTracked(client providerClient, user, name string) trackedEvent {
	want := trackedEvent{
		Kind: "tracking", ContextKind: "user", UserKey: user, Key: name,
		EvaluationContext:    map[string]any{targetingKey: user, attrEmail: "a@example.com", attrAge: float64(31)},
		TrackingEventDetails: map[string]any{"currencyCode": "USD", "items": float64(3)},
	}

	switch client.image {
	case imageGo:
		delete(want.EvaluationContext, targetingKey)
	case imageJS:
		want.TrackingEventDetails["value"] = 99.77
	}

	return want
}

// driverSeconds is the time of the driver, which the providers stamp their events with, as the Date of an answer of
// its health request says it: the clock of the test is frozen.
func driverSeconds(ctx context.Context, t require.TestingT, driverURL string) int64 {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, driverURL+"/v1/health", http.NoBody)
	require.NoError(t, err)

	client := &http.Client{Timeout: callTimeout}

	resp, err := client.Do(req)
	require.NoError(t, err)

	defer func() { assert.NoError(t, resp.Body.Close()) }()

	date, err := http.ParseTime(resp.Header.Get("Date"))
	require.NoError(t, err)

	return date.Unix()
}

// trackingFeature tracks one event and finds it in what the tracking exporter of the relay wrote.
func trackingFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	evalContext := map[string]any{targetingKey: r.set, attrEmail: "a@example.com", attrAge: 31}
	config := r.config(r.key, evalContext)
	config.Options.DisableDataCollection, config.Options.DataFlushIntervalMs = false, flushMs

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, config))

	request := &trackRequest{
		Name:    "checkout-" + r.set,
		Details: trackDetails{Value: 99.77, Attributes: map[string]any{"currencyCode": "USD", "items": 3}},
	}
	if !r.client.web() {
		request.Context = evalContext
	}

	startedSec := driverSeconds(ctx, t, r.driverURL)

	sdk.track(ctx, t, request)

	require.EventuallyWithT(t, func(coll *assert.CollectT) {
		got := exportedEvents(coll, filepath.Join(r.exported, trackingDir), func(e *trackedEvent) bool {
			return e.Key == request.Name
		})
		require.Len(coll, got, 1)
		assert.GreaterOrEqual(coll, got[0].CreationDate, startedSec)
		// a server may write a Date that is up to a second old
		assert.LessOrEqual(coll, got[0].CreationDate, driverSeconds(ctx, coll, r.driverURL)+1)

		got[0].CreationDate = 0
		assert.Equal(coll, wantTracked(r.client, r.set, request.Name), got[0])
	}, rowTimeout/2, changeCheck)
}

// evaluationEventFeature evaluates once and finds the evaluation in what the exporter of the relay wrote: the relay
// records the evaluations it answers itself, and takes those a client evaluated from the client.
func evaluationEventFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	config := r.config(r.key, map[string]any{targetingKey: r.set, attrPlan: planPro})
	if r.client.collectsData() {
		config.Options.DisableDataCollection, config.Options.DataFlushIntervalMs = false, flushMs
	}

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, config))

	got := r.evaluate(ctx, t, sdk, evaluationRequest{
		FlagKey: planFlag, Type: typeString, Default: []byte(`"fallback"`),
		Context: map[string]any{targetingKey: r.set, attrPlan: planPro},
	})
	require.Equal(t, "pro-text", got.Value, got.ErrorMessage)

	want := featureEvent{
		Value:     "pro-text",
		Kind:      "feature",
		Context:   "user",
		UserKey:   r.set,
		Key:       planFlag,
		Variation: planPro,
	}

	require.EventuallyWithT(t, func(coll *assert.CollectT) {
		assert.Contains(coll, exportedEvents(coll, filepath.Join(r.exported, featuresDir), func(e *featureEvent) bool {
			return e.UserKey == r.set
		}), want)
	}, rowTimeout/2, changeCheck)
}
