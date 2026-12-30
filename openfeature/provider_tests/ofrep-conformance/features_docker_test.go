//go:build docker

package ofrepconformance_test

import (
	"context"
	"embed"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// The images of the drivers and the kinds of their clients.
const (
	imageDotnet = "dotnet"
	imageGo     = "go"
	imageJava   = "java"
	imageJS     = "js"
	imagePython = "python"

	kindOfrep     = "ofrep"
	kindOfrepWeb  = "ofrep-web"
	kindGoff      = "goff"
	kindInProcess = "goff-inprocess"
	kindContrib   = "goff-contrib"
	kindServer    = "ofrep-server"
	kindGoffWeb   = "goff-web"

	// The types of an evaluation.
	typeBoolean = "boolean"
	typeString  = "string"

	targetingKey = "targetingKey"
	// The attributes of the contexts that more than one feature sets.
	attrAge  = "age"
	attrPlan = "plan"
	planPro  = "pro"
	// eventChanged is the provider event of a changed configuration.
	eventChanged = "configurationChanged"
	stringFlag   = "string_flag"
	// helloValue is the answer of the string flag as the rows start with it.
	helloValue = "hello"
	// unchangedValue is the answer of the integer flag.
	unchangedValue = 7

	// shortPollMs is the poll interval of the clients that poll.
	shortPollMs = 1000
	// changeCheck is how often a client without events is asked again.
	changeCheck = 200 * time.Millisecond
)

//go:embed testdata/fixtures
var driverFixtures embed.FS

// providerClient is one SDK and provider of a driver.
type providerClient struct {
	image, kind string
}

// driverFeature is one feature of the table: the flags its rows start from and what a row does.
type driverFeature struct {
	applies func(providerClient) bool
	run     func(context.Context, *testing.T, *driverRow)
	name    string
	flags   string
	// segments replaces the segments of the flag set of the row.
	segments string
	// mode is the change stream a GO Feature Flag web provider follows.
	mode string
	// ownProxy gives each row a proxy of its own, for rows that cannot be told apart by their key.
	ownProxy bool
}

// driverRow is one client and one feature, with a flag set and a key of its own.
type driverRow struct {
	client    providerClient
	store     relayStore
	set       string
	key       string
	relayURL  string
	driverURL string
	exported  string
	proxy     *relayProxy
	proxyURL  string
	audiences *audiences
	feature   driverFeature
}

// wantDetails is what the SDK must answer, without the wording of an error message.
type wantDetails struct {
	Value        any            `json:"value"`
	FlagMetadata map[string]any `json:"flagMetadata"`
	Variant      string         `json:"variant"`
	Reason       string         `json:"reason"`
	ErrorCode    string         `json:"errorCode"`
}

// driverCase is one evaluation of the driver flags, with the answer of the clients that answer differently.
type driverCase struct {
	Clients map[string]wantDetails `json:"clients"`
	// Context is merged over the default context.
	Context map[string]any `json:"context"`
	Want    wantDetails    `json:"want"`
	Name    string         `json:"name"`
	Flag    string         `json:"flag"`
	Type    string         `json:"type"`
	Default jsontext.Value `json:"default"`
	// Uncacheable flags change with time or with a segment: the relay marks no answer of them cacheable.
	Uncacheable bool `json:"uncacheable"`
}

// scenarioAnswer is how a provider answers a scenario differently from the relay (provider-answers.json).
type scenarioAnswer struct {
	ErrorCode string `json:"errorCode"`
	Reason    string `json:"reason"`
}

// refusal is how a client surfaces a key that the relay does not know: at its start, or on its first evaluation.
type refusal struct {
	Code    string `json:"code"`
	Class   string `json:"class"`
	AtStart bool   `json:"atStart"`
}

func (c providerClient) String() string { return c.image + "/" + c.kind }

// web clients hold a static context and evaluate from a bulk answer.
func (c providerClient) web() bool { return c.kind == kindOfrepWeb || c.kind == kindGoffWeb }

func (c providerClient) ofrepWeb() bool { return c.kind == kindOfrepWeb }

func (c providerClient) goffWeb() bool { return c.kind == kindGoffWeb }

func (c providerClient) inProcess() bool { return c.kind == kindInProcess }

func (c providerClient) ofrep() bool { return strings.HasPrefix(c.kind, "ofrep") }

// collectsData are the clients that send the usage data of their provider.
func (c providerClient) collectsData() bool {
	return c.kind == kindGoff || c.kind == kindInProcess || c.kind == kindGoffWeb
}

// evaluatesOneByOne are the clients whose evaluations reach the exporter: the relay records none for the bulk answer a
// web client evaluates from.
func (c providerClient) evaluatesOneByOne() bool { return !c.web() }

// namesChanges are the clients whose change event names the changed flags; Go and .NET in process name none.
func (c providerClient) namesChanges() bool { return c.image == imageJS || c.image == imageJava }

// options are the options of a client: polling ones poll fast, and none caches an answer or sends usage data.
func (c providerClient) options() clientOptions {
	var options clientOptions

	switch c.kind {
	case kindGoffWeb, kindInProcess:
		options.PollIntervalMs, options.DisableDataCollection = shortPollMs, true
	case kindOfrepWeb:
		options.PollIntervalMs, options.Cache = shortPollMs, cacheOff
	case kindGoff:
		options.DisableDataCollection = true

		if c.image == imageGo {
			options.Cache = cacheOff
		}
	}

	return options
}

// driverClients are the clients of the drivers, as providerPins names them.
func driverClients() []providerClient {
	pins := providerPins()
	out := make([]providerClient, 0, len(pins))

	for _, name := range slices.Sorted(maps.Keys(pins)) {
		image, kind, _ := strings.Cut(name, "/")
		out = append(out, providerClient{image: image, kind: kind})
	}

	return out
}

func (r *driverRow) config(apiKey string, evalCtx map[string]any) *clientConfig {
	config := &clientConfig{
		Kind: r.client.kind, RelayURL: r.relayURL, APIKey: apiKey, Options: r.client.options(),
	}
	if r.client.web() {
		config.Context = evalCtx
	}

	config.Options.Mode = r.feature.mode

	return config
}

// publishBye changes the answer of the string flag from hello to bye.
func (r *driverRow) publishBye(t *testing.T) {
	t.Helper()

	const old = "defaultRule: {variation: hello}"

	require.Contains(t, r.feature.flags, old)
	r.store.publish(t, r.set, strings.Replace(r.feature.flags, old, "defaultRule: {variation: bye}", 1))
}

// start creates the client of the row, ready, with its key.
func (r *driverRow) start(ctx context.Context, t *testing.T) sdkClient {
	t.Helper()

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, r.config(r.key, defaultContext())))

	return sdk
}

// evaluate asks the client for a flag in a context: a web client changes its static context to it first.
func (r *driverRow) evaluate(
	ctx context.Context, t require.TestingT, sdk sdkClient, request evaluationRequest,
) details {
	if r.client.web() {
		sdk.setContext(ctx, t, request.Context)
		request.Context = nil
	}

	return sdk.evaluate(ctx, t, &request)
}

func defaultContext() map[string]any {
	return map[string]any{
		targetingKey: "user-1", attrEmail: "john.doe@gofeatureflag.org", "version": "10.0.0-10",
		"firstname": "john", "lastname": "doe", "anonymous": false, "professional": true, "rate": 3.14, attrAge: 30,
		"admin": true, "company_info": map[string]any{"name": "my_company", "size": 120},
		"labels": []string{planPro, "beta"},
	}
}

func assertDetails(t assert.TestingT, want *wantDetails, got *details) {
	metadata := got.FlagMetadata
	if len(metadata) == 0 {
		metadata = nil
	}

	wantMetadata := want.FlagMetadata
	if len(wantMetadata) == 0 {
		wantMetadata = nil
	}

	assert.Equal(t,
		wantDetails{
			Value: want.Value, Variant: want.Variant, Reason: want.Reason, ErrorCode: want.ErrorCode,
			FlagMetadata: wantMetadata,
		},
		wantDetails{
			Value: got.Value, Variant: got.Variant, Reason: got.Reason, ErrorCode: got.ErrorCode,
			FlagMetadata: metadata,
		}, "error message: %s", got.ErrorMessage)
	assert.Equal(t, want.ErrorCode != "", got.ErrorMessage != "", "error message %q", got.ErrorMessage)
}

func everyClient(providerClient) bool { return true }

func driverFeatures(t *testing.T) []driverFeature {
	t.Helper()

	flags := fixture.ReadString(t, driverFixtures, "driver_flags.yaml")
	cases := *fixture.JSON[[]driverCase](t, driverFixtures, "driver_cases.json")
	require.NotEmpty(t, cases)

	return []driverFeature{
		{name: "evaluation", flags: flags, applies: everyClient, run: evaluationFeature(cases)},
		{
			name: "scenarios", flags: readFile(t, "ofrep-scenarios", "flags.yaml"), applies: providerClient.ofrep,
			run: scenarioFeature(loadScenarios(t), javaAnswers(t)),
		},
		{
			name:    "evaluation event",
			flags:   flags,
			applies: providerClient.evaluatesOneByOne,
			run:     evaluationEventFeature,
		},
		{name: "flag change", flags: flags, applies: everyClient, run: changeFeature},
		{name: "flag change (sse)", flags: flags, mode: "sse", applies: providerClient.goffWeb, run: changeFeature},
		{name: "types", flags: flags, applies: providerClient.askedTypes, run: typesFeature},
		{name: "tracking", flags: flags, applies: providerClient.collectsData, run: trackingFeature},
		{
			name: "in process compatibility", applies: providerClient.inProcess, run: compatFeature,
			flags:    fixture.ReadString(t, driverFixtures, "driver_compat_flags.yaml"),
			segments: fixture.ReadString(t, driverFixtures, "driver_compat_segments.yaml"),
		},
		{name: "relay outage", flags: flags, applies: everyClient, run: outageFeature},
		{name: "revalidation", flags: flags, applies: providerClient.ofrepWeb, run: revalidationFeature},
		{name: "context change", flags: flags, applies: providerClient.ofrepWeb, run: contextChangeFeature},
		{
			name: "refused key", flags: flags, applies: everyClient, ownProxy: true,
			run: refusedKeyFeature("unknown-" + "key"),
		},
		{name: "missing key", flags: flags, applies: everyClient, ownProxy: true, run: refusedKeyFeature("")},
	}
}

// relayed adds what the relay puts into the metadata of an answer that a client gets from it: a client that evaluates
// in process or from the bulk answer has none of it.
func relayed(client providerClient, want wantDetails) wantDetails {
	if client.web() || client.kind == kindInProcess || want.ErrorCode != "" {
		return want
	}

	metadata := map[string]any{"gofeatureflag_cacheable": true}
	maps.Copy(metadata, want.FlagMetadata)
	want.FlagMetadata = metadata

	return want
}

func evaluationFeature(cases []driverCase) func(context.Context, *testing.T, *driverRow) {
	return func(ctx context.Context, t *testing.T, r *driverRow) {
		t.Helper()

		sdk := r.start(ctx, t)

		for idx := range cases {
			each := &cases[idx]

			want, differs := each.Clients[r.client.String()]
			if !differs {
				want = each.Want
				if !each.Uncacheable {
					want = relayed(r.client, want)
				}
			}

			evalContext := defaultContext()
			maps.Copy(evalContext, each.Context)

			got := r.evaluate(ctx, t, sdk, evaluationRequest{
				FlagKey: each.Flag, Type: each.Type, Default: each.Default, Context: evalContext,
			})

			t.Run(each.Name, func(t *testing.T) { assertDetails(t, &want, &got) })
		}
	}
}

func javaAnswers(t *testing.T) map[string]scenarioAnswer {
	t.Helper()

	var file struct {
		Providers map[string]struct {
			Answers map[string]scenarioAnswer `json:"answers"`
		} `json:"providers"`
	}

	raw := readFile(t, "ofrep-scenarios", "provider-answers.json")
	require.NoError(t, json.Unmarshal([]byte(raw), &file, jsonkit.Lenient()))
	require.NotEmpty(t, file.Providers["java"].Answers)

	return file.Providers["java"].Answers
}

// scenarioType is the type a scenario is evaluated as: that of its value, and for an answer with no value the type its
// flag key names.
func scenarioType(scen *scenario) (string, any) {
	// every default differs from the expected value, so that a value that came from the default fails
	switch value := scen.Body["value"].(type) {
	case nil:
		if strings.HasSuffix(scen.Flag, "_string") {
			return typeString, "the-default"
		}

		return typeBoolean, false
	case bool:
		return typeBoolean, !value
	case string:
		return typeString, "the-default"
	case float64:
		if strings.HasSuffix(scen.Flag, "_integer") {
			return "integer", -1
		}

		return "float", -1.5
	default:
		return "object", map[string]any{"default": true}
	}
}

// wantScenario is what an SDK surfaces of a scenario: an error gives the default value and the error code, an answer
// with no value gives the default value with the reason and variant of the answer.
func wantScenario(scen *scenario, fallback any) wantDetails {
	//nolint:errcheck // a body without the field has the zero value
	code, _ := scen.Body["errorCode"].(string)
	if code != "" {
		return wantDetails{Value: fallback, Reason: reasonError, ErrorCode: code}
	}

	//nolint:errcheck // a body without the field has the zero value
	variant, _ := scen.Body["variant"].(string)
	//nolint:errcheck // a body without the field has the zero value
	reason, _ := scen.Body["reason"].(string)

	value, hasValue := scen.Body["value"]
	if !hasValue {
		value = fallback
	}

	return wantDetails{Value: value, Variant: variant, Reason: reason}
}

func scenarioFeature(
	scenarios []scenario, java map[string]scenarioAnswer,
) func(context.Context, *testing.T, *driverRow) {
	return func(ctx context.Context, t *testing.T, r *driverRow) {
		t.Helper()

		sdk := r.start(ctx, t)

		for idx := range scenarios {
			scen := &scenarios[idx]
			typ, fallback := scenarioType(scen)

			raw, err := json.Marshal(fallback, jsonkit.Wire())
			require.NoError(t, err)

			// the default as the answer decodes
			var decoded any

			require.NoError(t, json.Unmarshal(raw, &decoded, jsonkit.Lenient()))

			want := wantScenario(scen, decoded)
			if answer, differs := java[scen.Name]; differs && r.client.image == imageJava {
				want = wantDetails{Value: decoded, Reason: answer.Reason, ErrorCode: answer.ErrorCode}
			}

			got := r.evaluate(ctx, t, sdk, evaluationRequest{
				FlagKey: scen.Flag, Type: typ, Default: raw, Context: scen.Context,
			})

			t.Run(scen.Name, func(t *testing.T) { assertScenario(t, scen, &want, &got) })
		}
	}
}

func assertScenario(t *testing.T, scen *scenario, want *wantDetails, got *details) {
	t.Helper()

	// the metadata of a scenario lists entries that must be there, not all of them
	metadata := got.FlagMetadata
	got.FlagMetadata = nil
	assertDetails(t, want, got)

	for key, value := range scen.Metadata {
		if isScalar(value) {
			assert.Equal(t, value, metadata[key], "metadata %s", key)
		}
	}

	for _, key := range scen.AbsentMetadata {
		assert.NotContains(t, metadata, key)
	}
}

func isScalar(value any) bool {
	switch value.(type) {
	case bool, string, float64:
		return true
	default:
		return false
	}
}

// reportsChanges are the clients that tell of a changed configuration.
func (c providerClient) reportsChanges() bool { return c.web() || c.kind == kindInProcess }

// changeFeature changes a flag while the client is up: the same instance answers the new value.
func changeFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	config := r.config(r.key, defaultContext())
	if r.client.goffWeb() {
		// the provider polls only while its stream is down, and never within a row: the stream must tell the change
		config.RelayURL, config.Options.PollIntervalMs = r.proxyURL, neverPollMs
	}

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, config))

	if r.client.goffWeb() {
		require.Eventually(t, func() bool { return r.proxy.streaming(r.key) }, rowTimeout/2, changeCheck,
			"the relay accepted no change stream of this client")
	}

	request := evaluationRequest{FlagKey: stringFlag, Type: typeString, Default: jsontext.Value(`"fallback"`)}

	if !r.client.web() {
		request.Context = defaultContext()
	}

	before := sdk.evaluate(ctx, t, &request)
	require.Equal(t, helloValue, before.Value, before.ErrorMessage)

	seen := 0
	if r.client.reportsChanges() {
		seen = sdk.events(ctx, t, 0).Last
	}

	r.publishBye(t)

	if r.client.reportsChanges() {
		mark := seen

		var changed []providerEvent

		for len(changed) == 0 {
			answer := sdk.events(ctx, t, seen)
			seen = answer.Last
			changed = slices.DeleteFunc(answer.Events, func(e providerEvent) bool {
				return e.Type != eventChanged
			})
		}

		var want []string
		if r.client.namesChanges() {
			want = []string{stringFlag}
		}

		assert.Equal(t, want, changed[0].FlagsChanged)

		after := sdk.evaluate(ctx, t, &request)
		assert.Equal(t, "bye", after.Value, after.ErrorMessage)
		assert.Equal(t, "bye", after.Variant)

		other := sdk.evaluate(ctx, t, unchangedRequest(r.client))
		assert.EqualValues(t, unchangedValue, other.Value, other.ErrorMessage)

		// one change is told once
		told := slices.DeleteFunc(sdk.events(ctx, t, mark).Events, func(e providerEvent) bool {
			return e.Type != eventChanged
		})
		assert.Len(t, told, 1)

		return
	}

	// a client with no events shows the change in its answers only; the relay reloads its store every second
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		after := sdk.evaluate(ctx, c, &request)
		assert.Equal(c, "bye", after.Value, after.ErrorMessage)
		assert.Equal(c, "bye", after.Variant)
	}, rowTimeout/2, changeCheck)

	other := sdk.evaluate(ctx, t, unchangedRequest(r.client))
	assert.EqualValues(t, unchangedValue, other.Value, other.ErrorMessage)
}

// unchangedRequest asks for a flag that a change row leaves as it is.
func unchangedRequest(client providerClient) *evaluationRequest {
	request := &evaluationRequest{FlagKey: "integer_flag", Type: typeInteger, Default: jsontext.Value(`-1`)}
	if !client.web() {
		request.Context = defaultContext()
	}

	return request
}

// refusedKeyFeature creates a client with a key that the relay does not know, behind a proxy of its own: the relay
// must answer every request of the client with 401, and the SDK must answer the code default.
func refusedKeyFeature(apiKey string) func(context.Context, *testing.T, *driverRow) {
	return func(ctx context.Context, t *testing.T, r *driverRow) {
		t.Helper()

		wants := *fixture.JSON[map[string]refusal](t, driverFixtures, "driver_refusals.json")
		want, listed := wants[r.client.String()]
		require.True(t, listed, "driver_refusals.json has no entry for %s", r.client)

		sdk := newSDKClient(r.driverURL, r.set)
		config := r.config(apiKey, defaultContext())
		config.RelayURL = r.proxyURL

		if failed := sdk.create(ctx, t, config); failed != nil {
			assert.Equal(t, want, refusal{AtStart: true, Code: failed.Code, Class: failed.Class}, failed.Message)
			assert.NotEmpty(t, failed.Message)
		} else {
			request := evaluationRequest{FlagKey: stringFlag, Type: typeString, Default: jsontext.Value(`"fallback"`)}
			if !r.client.web() {
				request.Context = defaultContext()
			}

			got := sdk.evaluate(ctx, t, &request)
			assert.Equal(t, "fallback", got.Value)
			assert.Equal(t, reasonError, got.Reason)
			assert.Equal(t, want, refusal{Code: got.ErrorCode}, got.ErrorMessage)
			assert.NotEmpty(t, got.ErrorMessage)
		}

		require.Eventually(t, func() bool { return len(r.proxy.answered()) > 0 }, rowTimeout/2, changeCheck)

		for _, answer := range r.proxy.answered() {
			assert.Equal(t, http.StatusUnauthorized, answer.status, "the relay answered %s", answer.path)
		}
	}
}
