package semaphore_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	configurationFlagsYaml    = "/configuration_flags.yaml"
	impossibleToCreateFlagset = "impossible to create flagset manager"
	invalidAPIKey             = "invalid-api-key"
	requestsEmptyJSON         = "requests/empty.json"
	requestsFilterFlagsJSON   = "requests/filter-flags.json"
	requestsInvalidJSONJSON   = "requests/invalid-json.json"
)

const mockConfigFlagsLocation = testdataDir + "/configuration/"

const (
	variationsBody = `{"variations":{"on":true}}`
	flagDyn        = "dyn"
	flagStatic     = "static"
	flagPlain      = "plain"
	flagEmpty      = "empty"
)

const statusKey = "semaphore_segmentStatus"

const betaFlag = "beta"

const segmentStatusFlags = `
beta:
  variations:
    on: true
    off: false
  targeting:
    - name: members
      query: targetingKey in segment("beta")
      variation: on
  defaultRule:
    variation: off
own:
  variations:
    on: true
    off: false
  metadata:
    semaphore_segmentStatus: its-own
  defaultRule:
    variation: on
plain:
  variations:
    on: true
    off: false
  defaultRule:
    variation: on
`

var errNoBody = errors.New("the stub flag has no body")

var errStoreDown = errors.New("the store is down")

// stubFlag is a flag that encodes as the JSON it is given.
type stubFlag struct {
	flagdef.Flag

	body string
}

// stubSet is a flag set of stub flags. It lists segments for the flags of use, as a flag set that implements
// [service.SegmentUser] does.
type stubSet struct {
	service.FlagSet

	flags map[string]flagdef.Flag
	use   map[string]segmentUse
}

type segmentUse struct {
	names    []string
	requires bool
	kind     flagdef.SegmentKind
}

// segmentSet adds the SegmentUser interface to a stub set.
type segmentSet struct {
	*stubSet
}

type downProvider struct{ segment.NoCapabilities }

func TestFlagConfigurationAPICtrl_Handler_DefaultMode(t *testing.T) {
	t.Parallel()

	type want struct {
		bodyLocation string
		statusCode   int
	}

	test := []struct {
		name        string
		requestBody string
		want        want
	}{
		{
			name:        "Test with empty body",
			requestBody: mockConfigFlagsLocation + requestsEmptyJSON,
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/empty.json",
			},
		},
		{
			name:        "Test with empty flags ",
			requestBody: mockConfigFlagsLocation + "requests/empty-flag-array.json",
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/empty-flag-array.json",
			},
		},
		{
			name:        "Filter flags",
			requestBody: mockConfigFlagsLocation + requestsFilterFlagsJSON,
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/filter-flags.json",
			},
		},
		{
			name:        "Invalid JSON",
			requestBody: mockConfigFlagsLocation + requestsInvalidJSONJSON,
			want: want{
				statusCode: http.StatusBadRequest,
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create config for default mode (no flagsets)
			cfg := relaymock.LogFileConfig(testdataDir + configurationFlagsYaml)
			flagsetManager := relaymock.NewDefault(t, &cfg)

			ctrl := semaphore.NewAPIFlagConfiguration(flagsetManager, &metric.Metrics{})

			// read the request body from the file
			requestBody, err := os.ReadFile(tt.requestBody)
			require.NoError(t, err)

			// Call the handler
			out, handlerErr := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
				RawBody: requestBody,
			})
			require.NoError(t, handlerErr)

			assert.Equal(t, tt.want.statusCode, out.Status)

			if tt.want.bodyLocation != "" {
				wantBody, readFileErr := os.ReadFile(tt.want.bodyLocation)
				require.NoError(t, readFileErr)
				assert.JSONEq(t, string(wantBody), jsonOf(t, out.Body))
			}
		})
	}
}

func TestFlagConfigurationAPICtrl_Handler_FlagsetMode(t *testing.T) {
	t.Parallel()

	const (
		configFlagsLocation  = testdataDir + configurationFlagsYaml
		configFlagsLocation2 = testdataDir + "/config_flags_v2.yaml"
	)

	type want struct {
		bodyLocation string
		statusCode   int
	}

	test := []struct {
		name        string
		requestBody string
		apiKey      string
		want        want
	}{
		{
			name:        "Test with empty body for flagset1",
			requestBody: mockConfigFlagsLocation + requestsEmptyJSON,
			apiKey:      flagset1ApiKey(),
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/empty.json",
			},
		},
		{
			name:        "Test with empty body for flagset2",
			requestBody: mockConfigFlagsLocation + requestsEmptyJSON,
			apiKey:      testsecret.Decode("ZmxhZ3NldDItYXBpLWtleQ=="),
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/empty2.json",
			},
		},
		{
			name:        "Filter flags for flagset1",
			requestBody: mockConfigFlagsLocation + requestsFilterFlagsJSON,
			apiKey:      flagset1ApiKey(),
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/filter-flags.json",
			},
		},
		{
			name:        "Invalid JSON",
			requestBody: mockConfigFlagsLocation + requestsInvalidJSONJSON,
			apiKey:      flagset1ApiKey(),
			want: want{
				statusCode: http.StatusBadRequest,
			},
		},
		{
			name:        "API key not linked to a flagset",
			requestBody: mockConfigFlagsLocation + requestsEmptyJSON,
			apiKey:      invalidAPIKey,
			want: want{
				statusCode: http.StatusUnauthorized,
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create config for flagset mode
			flagsetManager := relaymock.NewNamed(
				t,
				relaymock.Named{
					Name:    "flagset1",
					APIKeys: []string{flagset1ApiKey()},
					Config:  relaymock.LogFileConfig(configFlagsLocation),
				},
				relaymock.Named{
					Name:    "flagset2",
					APIKeys: []string{"flagset2-api-key"},
					Config:  relaymock.LogFileConfig(configFlagsLocation2),
				},
			)

			ctrl := semaphore.NewAPIFlagConfiguration(flagsetManager, &metric.Metrics{})

			// read the request body from the file
			requestBody, err := os.ReadFile(tt.requestBody)
			require.NoError(t, err)

			// Call the handler, with the API key if provided
			out, err := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
				Request: semaphore.NewRequest(tt.apiKey, protocol.MIMEApplicationJSON),
				RawBody: requestBody,
			})

			if tt.want.statusCode == http.StatusUnauthorized && tt.apiKey == invalidAPIKey {
				require.Error(t, err, "handler should return an error for invalid API key")

				he := &helper.HTTPError{}

				ok := errors.As(err, &he)
				if ok {
					assert.Equal(t, tt.want.statusCode, he.Code)
				}

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want.statusCode, out.Status)

			if tt.want.bodyLocation != "" {
				wantBody, readFileErr := os.ReadFile(tt.want.bodyLocation)
				require.NoError(t, readFileErr)
				assert.JSONEq(t, string(wantBody), jsonOf(t, out.Body))
			}
		})
	}
}

func TestFlagConfigurationAPICtrl_Handler_FlagConfigurationMetric(t *testing.T) {
	t.Parallel()

	const (
		metricName = "semaphore_flag_configuration_total"
		want       = "# HELP " + metricName + " Counter events for number of configuration api requests.\n" +
			"# TYPE " + metricName + " counter\n" +
			metricName + " 1\n"
	)

	flagsetManager := relaymock.NewNamed(
		t,
		relaymock.Named{
			Name:    "flagset1",
			APIKeys: []string{flagset1ApiKey()},
			Config:  relaymock.FileConfig(testdataDir + configurationFlagsYaml),
		},
	)

	tests := []struct {
		name           string
		flagsetManager service.FlagSetResolver
		requestBody    string
		apiKey         string
		wantStatusCode int
	}{
		{
			name:           "successful request",
			flagsetManager: flagsetManager,
			requestBody:    mockConfigFlagsLocation + requestsFilterFlagsJSON,
			apiKey:         flagset1ApiKey(),
			wantStatusCode: http.StatusOK,
		},
		{
			name:           "invalid request body",
			flagsetManager: flagsetManager,
			requestBody:    mockConfigFlagsLocation + requestsInvalidJSONJSON,
			apiKey:         flagset1ApiKey(),
			wantStatusCode: http.StatusBadRequest,
		},
		{
			name:           "API key not linked to a flagset",
			flagsetManager: flagsetManager,
			requestBody:    mockConfigFlagsLocation + requestsEmptyJSON,
			apiKey:         invalidAPIKey,
			wantStatusCode: http.StatusUnauthorized,
		},
		{
			name:           "flagset manager not initialized",
			flagsetManager: nil,
			requestBody:    mockConfigFlagsLocation + requestsEmptyJSON,
			wantStatusCode: http.StatusInternalServerError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, metricsErr := metric.NewMetrics()
			require.NoError(t, metricsErr)

			requestBody, metricsErr := os.ReadFile(tt.requestBody)
			require.NoError(t, metricsErr)

			ctrl := semaphore.NewAPIFlagConfiguration(tt.flagsetManager, metrics)
			out, handlerErr := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
				Request: semaphore.NewRequest(tt.apiKey, protocol.MIMEApplicationJSON),
				RawBody: requestBody,
			})

			var statusCode int
			if handlerErr == nil {
				statusCode = out.Status
			} else {
				var he *helper.HTTPError
				require.ErrorAs(t, handlerErr, &he)
				statusCode = he.Code
			}

			assert.Equal(t, tt.wantStatusCode, statusCode)
			assert.NoError(t, testutil.GatherAndCompare(metrics.Registry, strings.NewReader(want), metricName))
		})
	}
}

// TestFlagConfigurationAPICtrl_Handler_TrackEvents checks that the configuration states whether each flag tracks its
// events: a flag that says nothing tracks them, and a provider that reads the field as a plain boolean (the .NET one)
// would not send the evaluation events of that flag.
func TestFlagConfigurationAPICtrl_Handler_TrackEvents(t *testing.T) {
	t.Parallel()

	cfg := relaymock.LogFileConfig(testdataDir + "/configuration_trackevents.yaml")
	ctrl := semaphore.NewAPIFlagConfiguration(relaymock.NewDefault(t, &cfg), &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
		Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
		RawBody: []byte(`{}`),
	})
	require.NoError(t, err)

	var got struct {
		Flags map[string]struct {
			TrackEvents *bool `json:"trackEvents"`
		} `json:"flags"`
	}

	require.NoError(t, json.Unmarshal([]byte(jsonOf(t, out.Body)), &got, jsonkit.Lenient()))

	want := map[string]bool{"default-tracked": true, "explicitly-tracked": true, "not-tracked": false}
	have := map[string]bool{}

	for name, flag := range got.Flags {
		require.NotNil(t, flag.TrackEvents, "the flag %s does not say whether it tracks", name)

		have[name] = *flag.TrackEvents
	}

	assert.Equal(t, want, have)
}

// TestFlagConfigurationAPICtrl_Handler_NoFlagIsAnEmptyMap checks that a configuration without any flag still carries
// the flags member, as an empty object: the Java provider takes an answer with no flag map for a failed refresh, and
// keeps the flags it has when the last flag of a set is removed.
func TestFlagConfigurationAPICtrl_Handler_NoFlagIsAnEmptyMap(t *testing.T) {
	t.Parallel()

	cfg := relaymock.LogFileConfig(testdataDir + configurationFlagsYaml)
	ctrl := semaphore.NewAPIFlagConfiguration(relaymock.NewDefault(t, &cfg), &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
		Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
		RawBody: []byte(`{"flags":["no-such-flag"]}`),
	})
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, out.Status)
	assert.JSONEq(t, `{"flags":{}}`, jsonOf(t, out.Body))
}

// TestFlagConfigurationAPICtrl_Handler_ErrorAnswerHasNoFlags checks that an answer that failed carries the error and
// no flags member.
func TestFlagConfigurationAPICtrl_Handler_ErrorAnswerHasNoFlags(t *testing.T) {
	t.Parallel()

	cfg := relaymock.LogFileConfig(testdataDir + configurationFlagsYaml)
	ctrl := semaphore.NewAPIFlagConfiguration(relaymock.NewDefault(t, &cfg), &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
		Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
		RawBody: []byte(`{not json`),
	})
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, out.Status)

	var got map[string]any

	require.NoError(t, json.Unmarshal([]byte(jsonOf(t, out.Body)), &got, jsonkit.Lenient()))
	assert.Equal(t, semaphore.FlagConfigErrorInvalidRequest, got["errorCode"])
	assert.NotContains(t, got, "flags")
	assert.Contains(t, got["errorDetails"], "impossible to read request body")
}

func (f stubFlag) MarshalJSON() ([]byte, error) {
	if f.body == "" {
		return nil, errNoBody
	}

	return []byte(f.body), nil
}

func (s *stubSet) GetFlagsFromCache() (map[string]flagdef.Flag, error) { return s.flags, nil }

func (*stubSet) GetCacheRefreshDate() time.Time { return time.Time{} }

func (*stubSet) GetEvaluationContextEnrichment() map[string]any { return nil }

func (s segmentSet) FlagSegments(flagKey string) ([]string, bool) {
	use := s.use[flagKey]

	return use.names, use.requires
}

func (s segmentSet) FlagSegmentKind(flagKey string) flagdef.SegmentKind { return s.use[flagKey].kind }

func (s segmentSet) FlagInProcess(flagKey string) (*flagdef.InternalFlag, string) {
	return nil, s.use[flagKey].kind.Refusal()
}

// The flag configuration lists, for a flag whose rules use segments, the names of the segments and whether the flag
// needs the server to be evaluated (a dynamic segment); a flag that uses none has neither field. The names of the
// segments are all that is listed.
func TestFlagConfigurationAPICtrl_Handle_Segments(t *testing.T) {
	t.Parallel()

	flags := func() map[string]flagdef.Flag {
		return map[string]flagdef.Flag{
			flagDyn:    stubFlag{body: variationsBody},
			flagStatic: stubFlag{body: variationsBody},
			flagPlain:  stubFlag{body: variationsBody},
			flagEmpty:  stubFlag{body: `{}`},
		}
	}

	uses := map[string]segmentUse{
		flagDyn:    {names: []string{"audience", betaFlag}, requires: true},
		flagStatic: {names: []string{betaFlag}},
		flagEmpty:  {names: []string{betaFlag}},
	}

	tests := []struct {
		set       service.FlagSet
		wantFlags map[string]string
		name      string
	}{
		{
			name: "flags that use segments",
			set:  segmentSet{&stubSet{flags: flags(), use: uses}},
			wantFlags: map[string]string{
				flagDyn:    `{"variations":{"on":true},"segments":["audience","beta"],"requiresServerEvaluation":true}`,
				flagStatic: `{"variations":{"on":true},"segments":["beta"],"requiresServerEvaluation":false}`,
				flagPlain:  variationsBody,
				flagEmpty:  `{"segments":["beta"],"requiresServerEvaluation":false}`,
			},
		},
		{
			name: "a flag set that does not list segments",
			set:  &stubSet{flags: flags(), use: uses},
			wantFlags: map[string]string{
				flagDyn:    variationsBody,
				flagStatic: variationsBody,
				flagPlain:  variationsBody,
				flagEmpty:  `{}`,
			},
		},
		{
			name: "no flag uses a segment",
			set:  segmentSet{&stubSet{flags: flags()}},
			wantFlags: map[string]string{
				flagDyn:    variationsBody,
				flagStatic: variationsBody,
				flagPlain:  variationsBody,
				flagEmpty:  `{}`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctrl := semaphore.NewAPIFlagConfiguration(&relaymock.Resolver{Set: tt.set}, &metric.Metrics{})

			out, err := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
				RawBody: []byte(`{}`),
			})
			require.NoError(t, err)
			require.Equal(t, 200, out.Status)

			encoded, err := json.Marshal(out.Body.Flags, jsonkit.Wire())
			require.NoError(t, err)

			var got map[string]jsontext.Value

			require.NoError(t, json.Unmarshal(encoded, &got, jsonkit.Lenient()))
			require.Len(t, got, len(tt.wantFlags))

			for key, want := range tt.wantFlags {
				assert.JSONEq(t, want, string(got[key]), key)
			}
		})
	}
}

// A flag that is not encoded as a JSON object cannot carry the fields: the response fails to encode instead of
// producing a document that is not valid.
func TestFlagConfigurationAPICtrl_Handle_SegmentsOfAFlagThatIsNotAnObject(t *testing.T) {
	t.Parallel()

	set := segmentSet{&stubSet{
		flags: map[string]flagdef.Flag{"odd": stubFlag{body: `[1]`}},
		use:   map[string]segmentUse{"odd": {names: []string{betaFlag}}},
	}}

	ctrl := semaphore.NewAPIFlagConfiguration(&relaymock.Resolver{Set: set}, &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &semaphore.FlagConfigurationInput{
		Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
		RawBody: []byte(`{}`),
	})
	require.NoError(t, err)

	// the answer is encoded before its status is chosen: the failure is an error answer
	assert.Equal(t, http.StatusInternalServerError, out.Status)
	assert.Equal(t, semaphore.FlagConfigErrorRetrievingFlags, out.Body.ErrorCode)

	assert.Nil(t, out.Body.Flags)
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*stubSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

// Capabilities states that the set knows the segments of its flags.
func (s segmentSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Segments: s}
}

func (downProvider) Contains(context.Context, []segment.Lookup) error { return errStoreDown }

// The v1 evaluation and all flags responses carry semaphore_segmentStatus for an evaluation whose segment lookups
// were not healthy, and nothing for a flag without a segment.
func TestSegmentStatusInTheV1Responses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		provider   segment.Provider
		name       string
		flag       string
		wantStatus string
	}{
		{
			name:       "store error",
			flag:       betaFlag,
			provider:   downProvider{},
			wantStatus: `"semaphore_segmentStatus":"STORE_ERROR"`,
		},
		{name: "a flag without a segment", flag: "plain", provider: downProvider{}},
		{name: "healthy", flag: betaFlag, provider: segment.NewMemoryProvider(map[string][]string{"beta": {"user"}})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "flags.yaml")
			require.NoError(t, os.WriteFile(path, []byte(segmentStatusFlags), 0o600))

			cfg := relaymock.FileConfig(path)
			cfg.SegmentProvider = tt.provider
			manager := relaymock.NewDefault(t, &cfg)
			body := `{"evaluationContext": {"key": "user"}, "defaultValue": false}`

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/v1/feature/"+tt.flag+"/eval", strings.NewReader(body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", tt.flag)
			require.NoError(t, semaphore.NewFlagEval(manager, &metric.Metrics{}).Handler(rec, req))
			assertV1Status(t, tt.wantStatus, rec.Body.String())

			all := httptest.NewRecorder()
			allReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags",
				strings.NewReader(`{"evaluationContext": {"key": "user"}}`))
			allReq.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			require.NoError(t, semaphore.NewAllFlags(manager, &metric.Metrics{}).Handler(all, allReq))

			var states struct {
				Flags map[string]struct {
					Metadata map[string]any `json:"metadata"`
				} `json:"flags"`
			}

			require.NoError(t, json.Unmarshal(all.Body.Bytes(), &states, jsonkit.Lenient()))
			require.Contains(t, states.Flags, betaFlag)
			require.Contains(t, states.Flags, "plain")
			require.Contains(t, states.Flags, "own")

			wantBeta := ""
			if _, down := tt.provider.(downProvider); down {
				wantBeta = "STORE_ERROR"
			}

			assert.Equal(t, wantBeta, statusOf(states.Flags[betaFlag].Metadata), "the flag with a segment")
			assert.Empty(t, statusOf(states.Flags["plain"].Metadata), "a flag without a segment")
			assert.Equal(t, "its-own", states.Flags["own"].Metadata[statusKey], "a flag's own metadata is kept")
		})
	}
}

func assertV1Status(t *testing.T, want, body string) {
	t.Helper()

	if want == "" {
		assert.NotContains(t, body, "semaphore_segmentStatus")

		return
	}

	assert.Contains(t, body, want)
}

func statusOf(metadata map[string]any) string {
	//nolint:errcheck // optional type assertion in test fake or helper
	status, _ := metadata[statusKey].(string)

	return status
}

func flagset1ApiKey() string {
	return testsecret.Decode("ZmxhZ3NldDEtYXBpLWtleQ==")
}
