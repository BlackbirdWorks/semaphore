package webhooknotifier_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/signer"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	// targetSink and targetUnreachable stand for the URL of a local endpoint that answers, and of one that is gone.
	targetSink        = "sink"
	targetUnreachable = "unreachable"
	testFlagThree     = "test-flag3"
	xHubSignature256  = "X-Hub-Signature-256"
	xCustom           = "X-Custom"
	first             = "first"
	second            = "second"
)

type webhookNotifierFields struct {
	Secret string
}

type webhookNotifierExpected struct {
	headers    map[string][]string
	errHasNot  string
	errorMsg   string
	bodyPath   string
	signature  string
	wantMeta   bool
	wantSigned bool
	err        bool
}

type webhookNotifierArgs struct {
	diff       notifier.DiffCache
	headers    map[string][]string
	url        string
	statusCode int
	noMeta     bool
}

type webhookNotifierCase struct {
	fields   webhookNotifierFields
	name     string
	expected webhookNotifierExpected
	args     webhookNotifierArgs
}

func runWebhookNotifierTests(t *testing.T, tests []webhookNotifierCase) {
	t.Helper()

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runWebhookCase(t, tt)
		})
	}
}

// runWebhookCase notifies the diff of the case and checks the error, or the request the endpoint received.
func runWebhookCase(t *testing.T, tt *webhookNotifierCase) {
	t.Helper()

	sink := httpsink.New(t, tt.args.statusCode)
	original := http.Header(tt.args.headers).Clone()
	whNotifier := webhooknotifier.Notifier{
		HTTPClient:  testclient.New(t),
		EndpointURL: resolveTarget(t, tt.args.url, sink),
		Secret:      tt.fields.Secret,
		Headers:     tt.args.headers,
	}

	if !tt.args.noMeta {
		whNotifier.Meta = map[string]string{metaHostnameKey: "toto"}
	}

	err := whNotifier.Notify(t.Context(), tt.args.diff)

	if tt.expected.err {
		require.Error(t, err)
		assert.ErrorContains(t, err, tt.expected.errorMsg)

		if tt.expected.errHasNot != "" {
			assert.NotContains(t, err.Error(), tt.expected.errHasNot)
		}

		return
	}

	require.NoError(t, err)

	reqs := sink.Requests()
	require.Len(t, reqs, 1)
	assertRequest(t, tt, reqs[0])

	// the headers of the configuration are not changed by the notification
	assert.Equal(t, original, http.Header(whNotifier.Headers))
}

// resolveTarget turns the placeholder URLs of the cases into the URL of the local endpoint, or of a gone one.
func resolveTarget(t *testing.T, target string, sink *httpsink.Sink) string {
	t.Helper()

	switch {
	case target == targetSink:
		return sink.URL
	case strings.HasPrefix(target, targetUnreachable):
		return httpsink.Unreachable(t) + strings.TrimPrefix(target, targetUnreachable)
	default:
		return target
	}
}

// assertRequest checks the request the endpoint received against the expectation of the case.
func assertRequest(t *testing.T, tt *webhookNotifierCase, req httpsink.Request) {
	t.Helper()

	wantSignature := tt.expected.signature
	if tt.expected.wantSigned {
		wantSignature = signer.Sign([]byte(req.Body), []byte(tt.fields.Secret))
	}

	assert.Equal(t, wantSignature, req.Header.Get(xHubSignature256))

	if tt.expected.bodyPath != "" {
		content, readErr := os.ReadFile(tt.expected.bodyPath)
		require.NoError(t, readErr)
		assert.JSONEq(t, string(content), req.Body)
	}

	for name, values := range tt.expected.headers {
		assert.Equal(t, values, req.Header.Values(name), name)
	}

	if tt.expected.wantMeta {
		var got map[string]any

		require.NoError(t, jsonv2.Unmarshal([]byte(req.Body), &got, jsonkit.Lenient()))
		assert.NotEmpty(t, got["meta"])
	}
}

func TestNotifier_Notify(t *testing.T) {
	t.Parallel()

	runWebhookNotifierTests(t, []webhookNotifierCase{
		{
			name: "should call webhook and have valid results",
			fields: webhookNotifierFields{
				Secret: testSecret(),
			},
			expected: webhookNotifierExpected{
				bodyPath:  "./testdata/should_call_webhook_and_have_valid_results.json",
				signature: "sha256=813bb118d9ac870a1264c2e5ce2a9a95c46246c52312ff77201d6d6b826f4ed6",
			},
			args: webhookNotifierArgs{
				url:        targetSink,
				statusCode: http.StatusOK,
				diff: notifier.DiffCache{
					Added: map[string]flagdef.Flag{
						testFlagThree: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
								fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
								fixtures.VariationTrue:    new(any(fixtures.PlaceholderTest)),
							},
							DefaultRule: &flagdef.Rule{
								Name: new(fixtures.RuleDefault),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 95,
									fixtures.VariationTrue:  5,
								},
							},
						},
					},
					Deleted: map[string]flagdef.Flag{
						"test-flag": &flagdef.InternalFlag{
							Rules: &[]flagdef.Rule{
								{
									Name:  new(fixtures.RuleOne),
									Query: new("key eq \"random-key\""),
									Percentages: &map[string]float64{
										fixtures.VariationFalse: 0,
										fixtures.VariationTrue:  100,
									},
								},
							},
							Variations: &map[string]*any{
								fixtures.VariationDefault: new(any(false)),
								fixtures.VariationFalse:   new(any(false)),
								fixtures.VariationTrue:    new(any(true)),
							},
							DefaultRule: &flagdef.Rule{
								Name:            new(fixtures.RuleDefault),
								VariationResult: new(fixtures.VariationDefault),
							},
						},
					},
					Updated: map[string]notifier.DiffUpdated{
						"test-flag2": {
							Before: &flagdef.InternalFlag{
								Rules: &[]flagdef.Rule{
									{
										Name:  new(fixtures.RuleOne),
										Query: new("key eq \"not-a-key\""),
										Percentages: &map[string]float64{
											fixtures.VariationFalse: 0,
											fixtures.VariationTrue:  100,
										},
									},
								},
								Variations: &map[string]*any{
									fixtures.VariationDefault: new(any(false)),
									fixtures.VariationFalse:   new(any(false)),
									fixtures.VariationTrue:    new(any(true)),
								},
								DefaultRule: &flagdef.Rule{
									Name:            new(fixtures.RuleDefault),
									VariationResult: new(fixtures.VariationDefault),
								},
							},
							After: &flagdef.InternalFlag{
								Rules: &[]flagdef.Rule{
									{
										Name:  new(fixtures.RuleOne),
										Query: new("key eq \"not-a-key\""),
										Percentages: &map[string]float64{
											fixtures.VariationFalse: 0,
											fixtures.VariationTrue:  100,
										},
									},
								},
								Variations: &map[string]*any{
									fixtures.VariationDefault: new(any(false)),
									fixtures.VariationFalse:   new(any(false)),
									fixtures.VariationTrue:    new(any(true)),
								},
								DefaultRule: &flagdef.Rule{
									Name:            new(fixtures.RuleDefault),
									VariationResult: new(fixtures.VariationDefault),
								},
								Disable: new(true),
							},
						},
					},
				},
			},
		},
		{
			name: "should not be signed if no secret",
			expected: webhookNotifierExpected{
				bodyPath:  "./testdata/should_not_be_signed_if_no_secret.json",
				signature: "",
			},
			args: webhookNotifierArgs{
				url:        targetSink,
				statusCode: http.StatusOK,
				diff: notifier.DiffCache{
					Added: map[string]flagdef.Flag{
						testFlagThree: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
								fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
								fixtures.VariationTrue:    new(any(fixtures.PlaceholderTest)),
							},
							DefaultRule: &flagdef.Rule{
								Name: new(fixtures.RuleDefault),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 95,
									fixtures.VariationTrue:  5,
								},
							},
						},
					},
					Deleted: map[string]flagdef.Flag{},
					Updated: map[string]notifier.DiffUpdated{},
				},
			},
		},
		{
			name: "should log if http code is superior to 399",
			expected: webhookNotifierExpected{
				err:      true,
				errorMsg: "error: while calling webhook, statusCode = 400",
			},
			args: webhookNotifierArgs{
				url:        targetSink,
				statusCode: http.StatusBadRequest,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "should log if error while calling webhook",
			expected: webhookNotifierExpected{
				err:      true,
				errorMsg: "error: while calling webhook: ",
			},
			args: webhookNotifierArgs{
				url:        targetUnreachable,
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "no endpointURL",
			expected: webhookNotifierExpected{
				err:      true,
				errorMsg: "invalid notifier configuration, no endpointURL provided for the webhook notifier",
			},
			args: webhookNotifierArgs{
				url:        "",
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "should use custom Headers",
			expected: webhookNotifierExpected{
				bodyPath:  "./testdata/should_not_be_signed_if_no_secret.json",
				signature: "",
				headers: map[string][]string{
					protocol.HeaderAuthorization: {"Bearer " + testsecret.Decode("YXV0aF90b2tlbg==")},
					protocol.HeaderContentType:   {protocol.MIMEApplicationJSON},
				},
			},
			args: webhookNotifierArgs{
				url:        targetSink,
				statusCode: http.StatusOK,
				headers: map[string][]string{
					protocol.HeaderAuthorization: {"Bearer " + testsecret.Decode("YXV0aF90b2tlbg==")},
				},
				diff: notifier.DiffCache{
					Added: map[string]flagdef.Flag{
						testFlagThree: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
								fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
								fixtures.VariationTrue:    new(any(fixtures.PlaceholderTest)),
							},
							DefaultRule: &flagdef.Rule{
								Name: new(fixtures.RuleDefault),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 95,
									fixtures.VariationTrue:  5,
								},
							},
						},
					},
					Deleted: map[string]flagdef.Flag{},
					Updated: map[string]notifier.DiffUpdated{},
				},
			},
		},
		{
			name: "the secret of the URL is not in the error",
			expected: webhookNotifierExpected{
				err: true, errorMsg: "connection refused", errHasNot: "SECRETMARKER",
			},
			args: webhookNotifierArgs{
				url:  targetUnreachable + "/hook?token=" + testsecret.Decode("U0VDUkVUTUFSS0VSLXE="),
				diff: notifier.DiffCache{},
			},
		},
		{
			name:     "no meta is set",
			expected: webhookNotifierExpected{wantMeta: true},
			args: webhookNotifierArgs{
				url:        targetSink,
				statusCode: http.StatusOK,
				noMeta:     true,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name:   "the configured headers are kept as they are",
			fields: webhookNotifierFields{Secret: testSecret()},
			expected: webhookNotifierExpected{
				headers: map[string][]string{
					xCustom:                    {first, second},
					protocol.HeaderContentType: {"application/json"},
				},
				wantSigned: true,
			},
			args: webhookNotifierArgs{
				url: targetSink, statusCode: http.StatusOK, diff: notifier.DiffCache{},
				headers: map[string][]string{
					xCustom: {first, second}, protocol.HeaderContentType: {"text/plain"},
					xHubSignature256: {"configured-signature"},
				},
			},
		},
	})
}

func testSecret() string {
	return testsecret.Decode("dGVzdC1zZWNyZXQ=")
}
