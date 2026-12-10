package ofrep_test

import (
	"embed"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var goldenFixtures embed.FS

const (
	goldenKey     = "tenant-a"
	goldenBody    = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
	goldenFlagKey = "f"
)

// goldenAnswer is what the stub flag set answers.
type goldenAnswer struct {
	result coremodel.RawVarResult
	name   string
}

func goldenValues() []goldenAnswer {
	kinds := []struct {
		name    string
		value   any
		variant string
	}{
		{"boolean", true, "on"},
		{"string", "blue", "color"},
		{"int", 42, "answer"},
		{"float", 1.5, "ratio"},
		{"object", map[string]any{"a": 1, "b": []any{"x", "y"}}, "obj"},
	}

	metadatas := []struct {
		metadata  map[string]any
		name      string
		status    segment.Status
		cacheable bool
	}{
		{name: "no-metadata"},
		{name: "cacheable", cacheable: true},
		{name: "rule-name", metadata: map[string]any{"evaluatedRuleName": "vip"}, cacheable: true},
		{name: "own-metadata", metadata: map[string]any{"team": "core", "level": 2}},
		{name: "own-metadata-cacheable", metadata: map[string]any{"team": "core"}, cacheable: true},
		{name: "stale-segment", status: segment.StatusStale, cacheable: true},
	}

	var out []goldenAnswer

	for _, kind := range kinds {
		for _, meta := range metadatas {
			out = append(out, goldenAnswer{
				name: "success/" + kind.name + "/" + meta.name,
				result: coremodel.RawVarResult{
					VariationType: kind.variant, Reason: flagdef.ReasonTargetingMatch, Value: kind.value,
					Cacheable: meta.cacheable, Metadata: meta.metadata, SegmentStatus: meta.status,
				},
			})
		}
	}

	return out
}

func goldenErrors() []goldenAnswer {
	errs := []struct {
		name, code string
	}{
		{"flag-not-found", flagdef.ErrorCodeFlagNotFound},
		{"targeting-key-missing", flagdef.ErrorCodeTargetingKeyMissing},
		{"parse-error", flagdef.ErrorCodeParseError},
		{"type-mismatch", flagdef.ErrorCodeTypeMismatch},
		{"general", flagdef.ErrorCodeGeneral},
	}

	out := []goldenAnswer{{
		name:   "success/disabled-flag",
		result: coremodel.RawVarResult{VariationType: "off", Reason: flagdef.ReasonDisabled, Value: false},
	}}

	for _, e := range errs {
		out = append(out, goldenAnswer{
			name:   "error/" + e.name,
			result: coremodel.RawVarResult{Reason: flagdef.ReasonError, ErrorCode: e.code, Failed: true},
		})
	}

	return out
}

// goldenRequest is one request to send to a controller.
type goldenRequest struct {
	headers     map[string]string
	name, body  string
	contentType string
	length      int64
	noKey       bool
}

func goldenRequests() []goldenRequest {
	return []goldenRequest{
		{name: "keyed", body: goldenBody, contentType: protocol.MIMEApplicationJSON, headers: map[string]string{
			"X-API-Key": goldenKey,
		}, length: -2},
		{name: "public", body: goldenBody, contentType: protocol.MIMEApplicationJSON, length: -2},
		{name: "public-unknown-length", body: goldenBody, contentType: protocol.MIMEApplicationJSON, length: -1},
		{name: "escaped-context", body: `{"context":{"targetingKey":"usér","n":{"a":1}}}`,
			contentType: protocol.MIMEApplicationJSON, length: -2},
	}
}

func goldenRefusals() []goldenRequest {
	return []goldenRequest{
		{name: "invalid-json", body: `{"context":`, contentType: protocol.MIMEApplicationJSON, length: -2},
		{name: "wrong-type", body: `{"context":[1]}`, contentType: protocol.MIMEApplicationJSON, length: -2},
		{name: "no-context", body: `{}`, contentType: protocol.MIMEApplicationJSON, length: -2},
		{name: "empty-body", body: ``, contentType: protocol.MIMEApplicationJSON, length: -2},
		{name: "text-plain", body: goldenBody, contentType: "text/plain", length: -2},
		{name: "no-targeting-key", body: `{"context":{"tier":"vip"}}`, contentType: protocol.MIMEApplicationJSON,
			length: -2},
		{name: "over-the-limit", body: goldenBody, contentType: protocol.MIMEApplicationJSON,
			length: ofrep.MaxBodyBytes + 1},
		{name: "no-flag-key", body: goldenBody, contentType: protocol.MIMEApplicationJSON, length: -2, noKey: true},
	}
}

// goldenSend sends the request to the controller and returns what a client sees: the status, the headers (names and
// values as they are set), the body and the error that the handler returns to the middleware.
func goldenSend(t *testing.T, ctrl *ofrep.EvaluateCtrl, in *goldenRequest) string {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags/"+goldenFlagKey,
		strings.NewReader(in.body))
	req.Header.Set(protocol.HeaderContentType, in.contentType)

	switch {
	case in.length >= -1:
		req.ContentLength = in.length
	default:
		req.ContentLength = int64(len(in.body))
	}

	for name, value := range in.headers {
		req.Header.Set(name, value)
	}

	if !in.noKey {
		req.SetPathValue("flagKey", goldenFlagKey)
	}

	rec := httptest.NewRecorder()
	err := ctrl.Evaluate(rec, req)

	var out strings.Builder

	fmt.Fprintf(&out, "status: %d\n", rec.Code)

	names := make([]string, 0, len(rec.Header()))
	for name := range rec.Header() {
		names = append(names, name)
	}

	slices.Sort(names)

	for _, name := range names {
		fmt.Fprintf(&out, "header %s: %s\n", name, strings.Join(rec.Header()[name], ","))
	}

	fmt.Fprintf(&out, "body: %q\n", rec.Body.String())

	if err != nil {
		fmt.Fprintf(&out, "error: %s\n", err.Error())

		var coded interface{ StatusCode() int }
		if errors.As(err, &coded) {
			fmt.Fprintf(&out, "error status: %d\n", coded.StatusCode())
		}
	}

	return out.String()
}

// The answers of a single evaluation are pinned byte for byte: status, header names and values, body, and the error
// the handler hands to the middleware, for every kind of value, every kind of metadata and every refusal. The fixture
// was recorded on the main branch before the response was built from preset values, and it stays as it was.
func TestEvaluate_SingleAnswersGolden(t *testing.T) {
	t.Parallel()

	var out strings.Builder

	answers := slices.Concat(goldenValues(), goldenErrors())
	for i := range answers {
		answer := &answers[i]
		set := &metadataFlagSet{result: answer.result}
		resolver := &mock.Resolver{
			Keyed: map[string]mock.KeyedAnswer{"": {Set: set}, goldenKey: {Set: set}}, Default: false,
		}
		ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

		for _, in := range goldenRequests() {
			fmt.Fprintf(&out, "## %s/%s\n%s\n", answer.name, in.name, goldenSend(t, &ctrl, &in))
		}
	}

	ok := &metadataFlagSet{result: coremodel.RawVarResult{
		VariationType: "on", Reason: flagdef.ReasonStatic, Value: true, Cacheable: true,
	}}
	resolver := &mock.Resolver{Keyed: map[string]mock.KeyedAnswer{"": {Set: ok}}}
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

	for _, in := range goldenRefusals() {
		fmt.Fprintf(&out, "## refusal/%s\n%s\n", in.name, goldenSend(t, &ctrl, &in))
	}

	unauthorised := goldenRequest{
		name: "unauthorised", body: goldenBody, contentType: protocol.MIMEApplicationJSON, length: -2,
		headers: map[string]string{"X-API-Key": "unknown"},
	}
	notLoaded := errors.New("the flag set is not loaded yet")
	unknownKey := errors.New("no flag set for the API key")
	refused := map[string]*mock.Resolver{
		"unauthorised":       {Keyed: map[string]mock.KeyedAnswer{"unknown": {Err: unknownKey}}},
		"flag-set-not-ready": {Keyed: map[string]mock.KeyedAnswer{"unknown": {Err: notLoaded}}},
		"admin-key":          {Keyed: map[string]mock.KeyedAnswer{"unknown": {Err: service.ErrAdminKey}}},
	}

	for _, name := range slices.Sorted(maps.Keys(refused)) {
		ctrl := ofrep.NewOFREPEvaluate(refused[name], &metric.Metrics{}, ofrep.EventStream{})
		fmt.Fprintf(&out, "## refusal/%s\n%s\n", name, goldenSend(t, &ctrl, &unauthorised))
	}

	require.NotEmpty(t, out.String())
	fixture.Assert(t, goldenFixtures, "single_answers.txt", out.String())
}
