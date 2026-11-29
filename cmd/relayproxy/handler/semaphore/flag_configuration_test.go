package semaphore_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/internal/protocol"
)

const (
	configurationFlagsYaml    = "/configuration_flags.yaml"
	flagset1ApiKey            = "flagset1-api-key"
	impossibleToCreateFlagset = "impossible to create flagset manager"
	invalidAPIKey             = "invalid-api-key"
	requestsEmptyJSON         = "requests/empty.json"
	requestsFilterFlagsJSON   = "requests/filter-flags.json"
	requestsInvalidJSONJSON   = "requests/invalid-json.json"
)

const mockConfigFlagsLocation = testdataDir + "/configuration/"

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
			cfg := mock.LogExporter(mock.FileConfig(testdataDir + configurationFlagsYaml))
			flagsetManager := mock.NewDefault(t, &cfg)

			ctrl := controller.NewAPIFlagConfiguration(flagsetManager, &metric.Metrics{})

			// read the request body from the file
			requestBody, err := os.ReadFile(tt.requestBody)
			require.NoError(t, err)

			// Call the handler
			out, handlerErr := ctrl.Handle(t.Context(), &controller.FlagConfigurationInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON),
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
			apiKey:      flagset1ApiKey,
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/empty.json",
			},
		},
		{
			name:        "Test with empty body for flagset2",
			requestBody: mockConfigFlagsLocation + requestsEmptyJSON,
			apiKey:      "flagset2-api-key",
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/empty2.json",
			},
		},
		{
			name:        "Filter flags for flagset1",
			requestBody: mockConfigFlagsLocation + requestsFilterFlagsJSON,
			apiKey:      flagset1ApiKey,
			want: want{
				statusCode:   http.StatusOK,
				bodyLocation: mockConfigFlagsLocation + "responses/filter-flags.json",
			},
		},
		{
			name:        "Invalid JSON",
			requestBody: mockConfigFlagsLocation + requestsInvalidJSONJSON,
			apiKey:      flagset1ApiKey,
			want: want{
				statusCode: http.StatusBadRequest,
			},
		},
		{
			name:        "API key not linked to a flagset",
			requestBody: mockConfigFlagsLocation + requestsEmptyJSON,
			apiKey:      invalidAPIKey,
			want: want{
				statusCode: http.StatusBadRequest,
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create config for flagset mode
			flagsetManager := mock.NewNamed(
				t,
				mock.Named{
					Name:    "flagset1",
					APIKeys: []string{flagset1ApiKey},
					Config:  mock.LogExporter(mock.FileConfig(configFlagsLocation)),
				},
				mock.Named{
					Name:    "flagset2",
					APIKeys: []string{"flagset2-api-key"},
					Config:  mock.LogExporter(mock.FileConfig(configFlagsLocation2)),
				},
			)

			ctrl := controller.NewAPIFlagConfiguration(flagsetManager, &metric.Metrics{})

			// read the request body from the file
			requestBody, err := os.ReadFile(tt.requestBody)
			require.NoError(t, err)

			// Call the handler, with the API key if provided
			out, err := ctrl.Handle(t.Context(), &controller.FlagConfigurationInput{
				Request: controller.NewRequest(tt.apiKey, protocol.MIMEApplicationJSON),
				RawBody: requestBody,
			})

			if tt.want.statusCode == http.StatusBadRequest && tt.apiKey == invalidAPIKey {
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

	flagsetManager := mock.NewNamed(
		t,
		mock.Named{
			Name:    "flagset1",
			APIKeys: []string{flagset1ApiKey},
			Config:  mock.FileConfig(testdataDir + configurationFlagsYaml),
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
			apiKey:         flagset1ApiKey,
			wantStatusCode: http.StatusOK,
		},
		{
			name:           "invalid request body",
			flagsetManager: flagsetManager,
			requestBody:    mockConfigFlagsLocation + requestsInvalidJSONJSON,
			apiKey:         flagset1ApiKey,
			wantStatusCode: http.StatusBadRequest,
		},
		{
			name:           "API key not linked to a flagset",
			flagsetManager: flagsetManager,
			requestBody:    mockConfigFlagsLocation + requestsEmptyJSON,
			apiKey:         invalidAPIKey,
			wantStatusCode: http.StatusBadRequest,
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

			ctrl := controller.NewAPIFlagConfiguration(tt.flagsetManager, metrics)
			out, handlerErr := ctrl.Handle(t.Context(), &controller.FlagConfigurationInput{
				Request: controller.NewRequest(tt.apiKey, protocol.MIMEApplicationJSON),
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

	cfg := mock.LogExporter(mock.FileConfig(testdataDir + "/configuration_trackevents.yaml"))
	ctrl := controller.NewAPIFlagConfiguration(mock.NewDefault(t, &cfg), &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &controller.FlagConfigurationInput{
		Request: controller.NewRequest("", protocol.MIMEApplicationJSON),
		RawBody: []byte(`{}`),
	})
	require.NoError(t, err)

	var got struct {
		Flags map[string]struct {
			TrackEvents *bool `json:"trackEvents"`
		} `json:"flags"`
	}

	require.NoError(t, json.Unmarshal([]byte(jsonOf(t, out.Body)), &got))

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

	cfg := mock.LogExporter(mock.FileConfig(testdataDir + configurationFlagsYaml))
	ctrl := controller.NewAPIFlagConfiguration(mock.NewDefault(t, &cfg), &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &controller.FlagConfigurationInput{
		Request: controller.NewRequest("", protocol.MIMEApplicationJSON),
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

	cfg := mock.LogExporter(mock.FileConfig(testdataDir + configurationFlagsYaml))
	ctrl := controller.NewAPIFlagConfiguration(mock.NewDefault(t, &cfg), &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &controller.FlagConfigurationInput{
		Request: controller.NewRequest("", protocol.MIMEApplicationJSON),
		RawBody: []byte(`{not json`),
	})
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, out.Status)

	var got map[string]any

	require.NoError(t, json.Unmarshal([]byte(jsonOf(t, out.Body)), &got))
	assert.Equal(t, string(controller.FlagConfigErrorInvalidRequest), got["errorCode"])
	assert.NotContains(t, got, "flags")
	assert.Contains(t, got["errorDetails"], "impossible to read request body")
}
