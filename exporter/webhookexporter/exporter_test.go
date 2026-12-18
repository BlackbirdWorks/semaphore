package webhookexporter_test

import (
	"context"
	"log/slog"
	"net/url"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	hostnameKey         = "hostname"
	httpValidComWebhook = "http://valid.com/webhook"
)

type webhookExportFields struct {
	Meta        map[string]string
	Headers     map[string][]string
	EndpointURL string
	Secret      string
	statusCode  int
	unreachable bool
}

type webhookExportArgs struct {
	logger        *slog.Logger
	featureEvents []exporter.ExportableEvent
}

type webhookExportExpected struct {
	headers      map[string][]string
	bodyFilePath string
	signHeader   string
}

type webhookExportCase struct {
	expected   webhookExportExpected
	name       string
	wantErrMsg string
	args       webhookExportArgs
	fields     webhookExportFields
	wantErr    bool
}

func runWebhookExportTests(t *testing.T, tests []webhookExportCase) {
	t.Helper()

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runWebhookExportCase(t, tt)
		})
	}
}

// runWebhookExportCase exports the events of the row to a sink and checks the error or the request.
func runWebhookExportCase(t *testing.T, tt *webhookExportCase) {
	t.Helper()

	sink := httpsink.New(t, tt.fields.statusCode)

	endpoint := tt.fields.EndpointURL

	switch {
	case tt.fields.unreachable:
		endpoint = httpsink.Unreachable(t)
	case endpoint == httpValidComWebhook:
		endpoint = sink.URL
	}

	webhookExp := &webhookexporter.Exporter{
		HTTPClient:  testclient.New(t),
		EndpointURL: endpoint,
		Secret:      tt.fields.Secret,
		Meta:        tt.fields.Meta,
		Headers:     tt.fields.Headers,
	}

	err := webhookExp.Export(logctx.With(context.Background(), tt.args.logger), tt.args.featureEvents)
	if tt.wantErr {
		assertWebhookError(t, tt, err, endpoint)

		return
	}

	require.NoError(t, err)

	reqs := sink.Requests()
	require.Len(t, reqs, 1)

	if tt.expected.bodyFilePath != "" {
		c, readFileErr := os.ReadFile(tt.expected.bodyFilePath)
		require.NoError(t, readFileErr)
		assert.JSONEq(t, string(c), reqs[0].Body)
	}

	if tt.expected.signHeader != "" {
		assert.Equal(t, tt.expected.signHeader, reqs[0].Header.Get("X-Hub-Signature-256"))
	}

	for name, values := range tt.expected.headers {
		assert.Equal(t, values, reqs[0].Header.Values(name), name)
	}
}

// assertWebhookError checks the error of a row that must fail.
func assertWebhookError(t *testing.T, tt *webhookExportCase, err error, endpoint string) {
	t.Helper()

	require.Error(t, err)

	if tt.wantErrMsg != "" {
		require.EqualError(t, err, tt.wantErrMsg)
	}

	if tt.fields.unreachable {
		parsed, parseErr := url.Parse(endpoint)
		require.NoError(t, parseErr)
		// the path of a webhook URL can be its secret: the error shows the scheme and the host only
		assert.Contains(t, err.Error(), `Post "`+parsed.Scheme+"://"+parsed.Host+`":`)
	}
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	exp := webhookexporter.Exporter{}
	assert.True(t, exp.IsBulk(), "the exporter is a bulk exporter")
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	logger := slog.Default()
	runWebhookExportTests(t, []webhookExportCase{
		{
			name: "Invalid EndpointURL",
			fields: webhookExportFields{
				EndpointURL: " http://invalid.com/",
			},
			wantErr:    true,
			wantErrMsg: "building the webhook request: parse \"[REDACTED]\": invalid URL",
		},
		{
			name: "valid without signature",
			fields: webhookExportFields{
				EndpointURL: httpValidComWebhook,
				statusCode:  200,
				Meta:        map[string]string{hostnameKey: hostnameKey},
			},
			args: webhookExportArgs{
				logger: logger,
				featureEvents: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: webhookExportExpected{
				bodyFilePath: "./testdata/valid_without_signature.json",
				signHeader:   "",
			},
			wantErr: false,
		},
		{
			name: "valid with signature",
			fields: webhookExportFields{
				EndpointURL: httpValidComWebhook,
				statusCode:  200,
				Meta:        map[string]string{hostnameKey: hostnameKey},
				Secret:      fixtures.SecretValue,
			},
			args: webhookExportArgs{
				logger: logger,
				featureEvents: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: webhookExportExpected{
				bodyFilePath: "./testdata/valid_with_signature.json",
				signHeader:   "sha256=f1f9766836d4e513035986c035ee9f091b895709be47a802b5840467007e1ec0",
			},
			wantErr: false,
		},
		{
			name: "http error while calling webhook",
			fields: webhookExportFields{
				EndpointURL: httpValidComWebhook,
				statusCode:  400,
				Meta:        map[string]string{hostnameKey: hostnameKey},
				Secret:      fixtures.SecretValue,
			},
			args: webhookExportArgs{
				logger: logger,
				featureEvents: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "error in the during the Do call",
			fields: webhookExportFields{
				EndpointURL: httpValidComWebhook,
				statusCode:  200,
				unreachable: true,
				Meta:        map[string]string{hostnameKey: hostnameKey},
				Secret:      fixtures.SecretValue,
			},
			args: webhookExportArgs{
				logger: logger,
				featureEvents: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "expect exporter to send custom headers",
			fields: webhookExportFields{
				EndpointURL: httpValidComWebhook,
				statusCode:  200,
				Meta:        map[string]string{hostnameKey: hostnameKey},
				Headers:     map[string][]string{"Authorization": {"Bearer " + testsecret.Decode("YXV0aF90b2tlbg==")}},
			},
			args: webhookExportArgs{
				logger: logger,
				featureEvents: []exporter.ExportableEvent{
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyABCD,
						CreationDate: 1617970547,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        "YO",
						Default:      false,
						Source:       fixtures.SourceServer,
						Version:      "",
						Metadata:     nil,
					},
					&exporter.FeatureEvent{
						Kind:         fixtures.KindFeature,
						ContextKind:  fixtures.UserKeyAnonymous,
						UserKey:      fixtures.UserKeyEFGH,
						CreationDate: 1617970701,
						Key:          fixtures.UserKeyRandom,
						Variation:    fixtures.VariationDefault,
						Value:        fixtures.ValueYO2,
						Default:      false,
						Version:      fixtures.VersionMajor127,
						Source:       fixtures.SourceServer,
						Metadata:     nil,
					},
				},
			},
			expected: webhookExportExpected{
				bodyFilePath: "./testdata/valid_without_signature.json",
				signHeader:   "",
				headers: map[string][]string{
					"Authorization": {"Bearer " + testsecret.Decode("YXV0aF90b2tlbg==")},
					"Content-Type":  {"application/json"},
				},
			},
			wantErr: false,
		},
	})
}
