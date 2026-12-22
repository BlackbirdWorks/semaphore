package integrationtests_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gofeatureflag "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag/pkg"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of this file run against the extras relay (bootstrap-extras.yaml, started by integration_tests.sh): it has
// exporters that write the batches they get to a directory, and a store the tests change with extras/publish.sh. The
// suite of this provider has its own flag sets: "go", API key "extras-go", and "go-change" for the test that changes
// its flags.
const (
	attrAge          = "age"
	attrTier         = "tier"
	attrEmail        = "email"
	extrasWait       = 30 * time.Second
	extrasPollEvery  = 50 * time.Millisecond
	extrasFlushEvery = 200 * time.Millisecond
	extrasChangeEach = 200 * time.Millisecond
)

type extrasEnv struct {
	url, dir, set string
}

// extras returns the address and the work directory of the extras relay; a missing variable fails the test.
func extras(t *testing.T, set string) extrasEnv {
	t.Helper()

	env := extrasEnv{url: os.Getenv("PROVIDER_EXTRAS_URL"), dir: os.Getenv("PROVIDER_EXTRAS_DIR"), set: set}
	require.NotEmpty(t, env.url, "PROVIDER_EXTRAS_URL: the extras relay is started by integration_tests.sh")
	require.NotEmpty(t, env.dir, "PROVIDER_EXTRAS_DIR: the extras relay is started by integration_tests.sh")

	return env
}

// publish writes a generation of the flag set of this suite (the flags of the file ../extras/<file>) and waits
// until the relay serves it: the flag extras_string answers wantString.
//
// A segments file (also under ../extras) given after the probe value is published with the flags.
func (e extrasEnv) publish(t *testing.T, file, wantString string, segmentFiles ...string) {
	t.Helper()

	script, err := filepath.Abs(filepath.Join("..", "extras", "publish.sh"))
	require.NoError(t, err)

	flags, err := filepath.Abs(filepath.Join("..", "extras", file))
	require.NoError(t, err)

	args := make([]string, 0, 3+len(segmentFiles))
	args = append(args, filepath.Join(e.dir, "store"), e.set, flags)

	for _, name := range segmentFiles {
		segments, absErr := filepath.Abs(filepath.Join("..", "extras", name))
		require.NoError(t, absErr)

		args = append(args, segments)
	}

	out, err := exec.CommandContext(t.Context(), script, args...).CombinedOutput()
	require.NoError(t, err, string(out))

	// This module does not import the packages of the relay: the probe has a transport of its own, closed with the test.
	probeTransport := &http.Transport{}
	t.Cleanup(probeTransport.CloseIdleConnections)

	probeClient := &http.Client{Transport: probeTransport}

	require.Eventually(t, func() bool {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost,
			e.url+"/ofrep/v1/evaluate/flags/extras_string", strings.NewReader(`{"context":{"targetingKey":"probe"}}`))
		if !assert.NoError(t, reqErr) {
			return false
		}

		req.Header.Set("X-Api-Key", extrasAccess(e.set))
		req.Header.Set("Content-Type", "application/json")

		resp, doErr := probeClient.Do(req)
		if doErr != nil {
			return false
		}

		//nolint:errcheck // best-effort cleanup in defer
		defer func() { _ = resp.Body.Close() }()

		var body struct {
			Value string `json:"value"`
		}

		decodeErr := json.UnmarshalRead(resp.Body, &body, json.MatchCaseInsensitiveNames(true))

		return decodeErr == nil && body.Value == wantString
	}, extrasWait, extrasPollEvery, "the relay does not serve %s", file)
}

// events returns the documents the exporter of that directory wrote ("features" or "tracking").
// A file read mid-write yields an error so the caller's Eventually loop can retry on the next tick.
func (e extrasEnv) events(dir string) ([]map[string]any, error) {
	files, err := filepath.Glob(filepath.Join(e.dir, dir, "*.json"))
	if err != nil {
		return nil, fmt.Errorf("glob events: %w", err)
	}

	out := []map[string]any{}

	for _, name := range files {
		raw, readErr := os.ReadFile(name)
		if readErr != nil {
			return nil, fmt.Errorf("read event file: %w", readErr)
		}

		scan := bufio.NewScanner(bytes.NewReader(raw))
		for scan.Scan() {
			var doc map[string]any

			unmarshalErr := json.Unmarshal(scan.Bytes(), &doc, json.MatchCaseInsensitiveNames(true))
			if unmarshalErr != nil {
				return nil, fmt.Errorf("decode event line: %w", unmarshalErr)
			}

			out = append(out, doc)
		}

		scanErr := scan.Err()
		if scanErr != nil {
			return nil, fmt.Errorf("scan event file: %w", scanErr)
		}
	}

	return out, nil
}

// eventWith waits for the event of that directory whose field has that value and returns it.
func (e extrasEnv) eventWith(t *testing.T, dir, field, value string) map[string]any {
	t.Helper()

	var found map[string]any

	require.Eventually(t, func() bool {
		docs, err := e.events(dir)
		if err != nil {
			return false
		}

		for _, doc := range docs {
			if doc[field] == value {
				found = doc

				return true
			}
		}

		return false
	}, extrasWait, extrasPollEvery, "no event with %s %q in %s", field, value, dir)

	return found
}

// shutdownProvider stops the provider within a bound.
func shutdownProvider(t *testing.T, provider *gofeatureflag.Provider) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), extrasWait)
	defer cancel()

	assert.NoError(t, provider.ShutdownWithContext(ctx))
}

// newExtrasProvider is a provider on the flag set of this suite; the data collector sends its events at once.
func newExtrasProvider(t *testing.T, env extrasEnv, evalType gofeatureflag.EvaluationType) *gofeatureflag.Provider {
	t.Helper()

	provider, err := gofeatureflag.NewProvider(gofeatureflag.ProviderOptions{
		Endpoint:                     env.url,
		APIKey:                       extrasAccess(env.set),
		EvaluationType:               evalType,
		FlagChangePollingInterval:    extrasChangeEach,
		DataCollectorCollectInterval: extrasFlushEvery,
	})
	require.NoError(t, err)

	return provider
}

func TestExtras_TrackingEvent(t *testing.T) {
	t.Parallel()

	env := extras(t, "go")
	env.publish(t, "flags-v1.yaml", "before")

	provider := newExtrasProvider(t, env, gofeatureflag.EvaluationTypeRemote)
	domain := t.Name()
	require.NoError(t, openfeature.SetNamedProviderAndWait(domain, provider))

	t.Cleanup(func() { shutdownProvider(t, provider) })

	client := openfeature.NewClient(domain)
	evalCtx := openfeature.NewEvaluationContext("go-user-1", map[string]any{attrEmail: "go@example.com", attrAge: 31})
	details := openfeature.NewTrackingEventDetails(99.77).Add("currencyCode", "USD").Add("items", 3)
	started := time.Now()
	checkout := fmt.Sprintf("go-checkout-%d", started.UnixNano())

	client.Track(t.Context(), checkout, evalCtx, details)

	got := env.eventWith(t, "tracking", "key", checkout)

	creation, ok := got["creationDate"].(float64)
	require.True(t, ok)
	assert.GreaterOrEqual(t, int64(creation), started.Unix())
	assert.LessOrEqual(t, int64(creation), time.Now().Unix())

	delete(got, "creationDate")

	// the provider sends the attributes of the context (the targeting key is its userKey) and of the details (the
	// numeric value is not one of them); the relay hands the event to the exporter as it got it
	assert.Equal(t, map[string]any{
		"kind":                 "tracking",
		"contextKind":          "user",
		"userKey":              "go-user-1",
		"key":                  checkout,
		"evaluationContext":    map[string]any{attrEmail: "go@example.com", attrAge: float64(31)},
		"trackingEventDetails": map[string]any{"currencyCode": "USD", "items": float64(3)},
	}, got)
}

func TestExtras_EvaluationEvent(t *testing.T) {
	t.Parallel()

	env := extras(t, "go")
	env.publish(t, "flags-v1.yaml", "before")

	provider := newExtrasProvider(t, env, gofeatureflag.EvaluationTypeRemote)
	domain := t.Name()
	require.NoError(t, openfeature.SetNamedProviderAndWait(domain, provider))

	t.Cleanup(func() { shutdownProvider(t, provider) })

	client := openfeature.NewClient(domain)
	user := fmt.Sprintf("go-user-%d", time.Now().UnixNano())
	value, err := client.StringValueDetails(t.Context(), "extras_targeted", "default",
		openfeature.NewEvaluationContext(user, map[string]any{attrTier: tierVIP}))
	require.NoError(t, err)
	assert.Equal(t, "vip-plan", value.Value)

	got := env.eventWith(t, "features", "userKey", user)
	assert.Equal(t, "feature", got["kind"])
	assert.Equal(t, "user", got["contextKind"])
	assert.Equal(t, "extras_targeted", got["key"])
	assert.Equal(t, "vip", got["variation"])
	assert.Equal(t, "vip-plan", got["value"])
	assert.Equal(t, false, got["default"])
}

// TestExtras_BulkConfiguration runs the provider in process: it fetches the whole flag configuration of the relay
// (POST /v1/flag/configuration) and evaluates every flag locally.
func TestExtras_BulkConfiguration(t *testing.T) {
	t.Parallel()

	env := extras(t, "go")
	env.publish(t, "flags-v1.yaml", "before")

	provider := newExtrasProvider(t, env, gofeatureflag.EvaluationTypeInProcess)
	domain := t.Name()
	require.NoError(t, openfeature.SetNamedProviderAndWait(domain, provider))

	t.Cleanup(func() { shutdownProvider(t, provider) })

	client := openfeature.NewClient(domain)
	ctx := openfeature.NewEvaluationContext("go-user-3", map[string]any{attrTier: "std"})

	gotBool, err := client.BooleanValueDetails(t.Context(), "extras_bool", false, ctx)
	require.NoError(t, err)
	assert.True(t, gotBool.Value)
	assert.Equal(t, "On", gotBool.Variant)
	assert.Equal(t, openfeature.StaticReason, gotBool.Reason)

	gotString, err := client.StringValueDetails(t.Context(), "extras_string", "default", ctx)
	require.NoError(t, err)
	assert.Equal(t, "before", gotString.Value)
	assert.Equal(t, "before", gotString.Variant)

	gotInt, err := client.IntValueDetails(t.Context(), "extras_int", -1, ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(42), gotInt.Value)
	assert.Equal(t, "answer", gotInt.Variant)

	gotFloat, err := client.FloatValueDetails(t.Context(), "extras_float", -1, ctx)
	require.NoError(t, err)
	assert.InDelta(t, 1.5, gotFloat.Value, 0)
	assert.Equal(t, "ratio", gotFloat.Variant)

	gotObject, err := client.ObjectValueDetails(t.Context(), "extras_object", map[string]any{}, ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"name": "semaphore", "retries": float64(3)}, gotObject.Value)
	assert.Equal(t, "config", gotObject.Variant)

	vip, err := client.StringValueDetails(t.Context(), "extras_targeted", "default",
		openfeature.NewEvaluationContext("go-user-3", map[string]any{attrTier: tierVIP}))
	require.NoError(t, err)
	assert.Equal(t, "vip-plan", vip.Value)
	assert.Equal(t, openfeature.TargetingMatchReason, vip.Reason)

	std, err := client.StringValueDetails(t.Context(), "extras_targeted", "default", ctx)
	require.NoError(t, err)
	assert.Equal(t, "standard-plan", std.Value)

	missing, err := client.StringValueDetails(t.Context(), "extras_missing", "default", ctx)
	require.Error(t, err)
	assert.Equal(t, "default", missing.Value)
	assert.Equal(t, openfeature.FlagNotFoundCode, missing.ErrorCode)
}

// TestExtras_FlagChange publishes a new generation of the flags and waits for the provider to tell the change (the
// in process provider polls the relay) and then to evaluate the new value.
func TestExtras_FlagChange(t *testing.T) {
	t.Parallel()

	env := extras(t, "go-change")
	env.publish(t, "flags-v1.yaml", "before")

	provider := newExtrasProvider(t, env, gofeatureflag.EvaluationTypeInProcess)
	domain := t.Name()

	// the provider tells a change when it loads the configuration the first time, and for every new one
	var changes atomic.Int32

	client := openfeature.NewClient(domain)
	callback := func(openfeature.EventDetails) { changes.Add(1) }
	client.AddHandler(openfeature.ProviderConfigChange, &callback)

	require.NoError(t, openfeature.SetNamedProviderAndWait(domain, provider))

	t.Cleanup(func() { shutdownProvider(t, provider) })

	ctx := openfeature.NewEvaluationContext("go-user-4", map[string]any{})

	require.Eventually(t, func() bool { return changes.Load() == 1 }, extrasWait, extrasPollEvery, "the first load")

	before, err := client.StringValueDetails(t.Context(), "extras_string", "default", ctx)
	require.NoError(t, err)
	assert.Equal(t, "before", before.Value)

	env.publish(t, "flags-v2.yaml", "after")

	require.Eventually(
		t,
		func() bool { return changes.Load() >= 2 },
		extrasWait,
		extrasPollEvery,
		"the change, events: %d",
		changes.Load(),
	)

	after, err := client.StringValueDetails(t.Context(), "extras_string", "default", ctx)
	require.NoError(t, err)
	assert.Equal(t, "after", after.Value)
	assert.Equal(t, "after", after.Variant)

	// the other flags did not change
	still, err := client.IntValueDetails(t.Context(), "extras_int", -1, ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(42), still.Value)
}

// extrasAccess is the API key of the flag set `set` of the extras suite.
func extrasAccess(set string) string {
	return "extras" + "-" + set
}
