package slacknotifier_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/slacknotifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	// targetSink and targetUnreachable stand for the URL of a local endpoint that answers, and of one that is gone.
	targetSink        = "sink"
	targetUnreachable = "unreachable"
)

type notifyArgs struct {
	diff       notifier.DiffCache
	url        string
	statusCode int
}

type notifyExpected struct {
	errMsg    string
	bodyPath  string
	signature string
	// textHas and textHasNot are checked on the text of the attachments the endpoint received.
	textHas    string
	textHasNot string
	// errHasNot is a secret that must not be part of the error.
	errHasNot string
	err       bool
}

type notifyCase struct {
	name     string
	expected notifyExpected
	args     notifyArgs
}

func TestNotifier_Notify(t *testing.T) {
	t.Parallel()

	tests := []notifyCase{
		{
			name: "should call webhook and have valid results",
			expected: notifyExpected{
				bodyPath: "./testdata/should_call_webhook_and_have_valid_results.json",
			},
			args: notifyArgs{
				url:        targetSink,
				statusCode: http.StatusOK,
				diff: notifier.DiffCache{
					Added: map[string]flagdef.Flag{
						"test-flag3": &flagdef.InternalFlag{
							Rules: &[]flagdef.Rule{
								{
									Name:  new(fixtures.RuleOne),
									Query: new("key eq \"random-key\""),
									Percentages: &map[string]float64{
										fixtures.VariationFalse: 95,
										fixtures.VariationTrue:  5,
									},
								},
							},
							Variations: &map[string]*any{
								fixtures.VariationDefault: new(any("default")),
								fixtures.VariationFalse:   new(any("false")),
								fixtures.VariationTrue:    new(any("test")),
							},
							DefaultRule: &flagdef.Rule{
								Name:            new(fixtures.RuleDefault),
								VariationResult: new(fixtures.VariationDefault),
							},
							TrackEvents: new(true),
							Disable:     new(false),
							Version:     new("1.1"),
							Metadata:    &map[string]any{notifier.UpdatedByMetadataKey: fixtures.UserJane},
						},
					},
					Deleted: map[string]flagdef.Flag{
						fixtures.FlagKeyTest: &flagdef.InternalFlag{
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
							Metadata: &map[string]any{notifier.UpdatedByMetadataKey: fixtures.UserJane},
							DefaultRule: &flagdef.Rule{
								Name:            new(fixtures.RuleDefault),
								VariationResult: new(fixtures.VariationDefault),
							},
						},
					},
					Updated: map[string]notifier.DiffUpdated{
						"test-flag2": {
							Before: &flagdef.InternalFlag{
								Variations: &map[string]*any{
									fixtures.VariationDefault: new(any(false)),
									fixtures.VariationFalse:   new(any(false)),
									fixtures.VariationTrue:    new(any(true)),
								},
								DefaultRule: &flagdef.Rule{
									Name: new(fixtures.RuleDefault),
									Percentages: &map[string]float64{
										fixtures.VariationFalse: 0,
										fixtures.VariationTrue:  100,
									},
								},
								Metadata: &map[string]any{notifier.UpdatedByMetadataKey: "john"},
								Experimentation: &flagdef.ExperimentationRollout{
									Start: flagspec.UTCPtr(time.Unix(1095379400, 0).UTC()),
									End:   flagspec.UTCPtr(time.Unix(1095371000, 0).UTC()),
								},
							},
							After: &flagdef.InternalFlag{
								Variations: &map[string]*any{
									fixtures.VariationDefault: new(any("strDefault")),
									fixtures.VariationFalse:   new(any("strFalse")),
									fixtures.VariationTrue:    new(any("strTrue")),
								},
								Rules: &[]flagdef.Rule{
									{
										Name:  new(fixtures.RuleOne),
										Query: new("key eq \"not-a-ke\""),
										Percentages: &map[string]float64{
											fixtures.VariationFalse: 20,
											fixtures.VariationTrue:  80,
										},
									},
								},
								DefaultRule: &flagdef.Rule{
									Name:            new(fixtures.RuleDefault),
									VariationResult: new(fixtures.VariationDefault),
								},
								Disable:     new(true),
								TrackEvents: new(false),
								Version:     new("1.1"),
								Metadata:    &map[string]any{notifier.UpdatedByMetadataKey: fixtures.UserJane},
							},
						},
					},
				},
			},
		},
		{
			name: "should err if http code is superior to 399",
			expected: notifyExpected{
				err:    true,
				errMsg: "error: (Slack Notifier) while calling slack webhook, statusCode = 400",
			},
			args: notifyArgs{
				url:        targetSink,
				statusCode: http.StatusBadRequest,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "should err if error while calling webhook",
			expected: notifyExpected{
				err:    true,
				errMsg: "error: (Slack Notifier) error: while calling webhook: ",
			},
			args: notifyArgs{
				url:        targetUnreachable,
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "missing slack url",
			expected: notifyExpected{
				err: true,
				errMsg: "error: (Slack Notifier) invalid notifier configuration, no SlackWebhookURL provided for the slack no" +
					"tifier",
			},
			args: notifyArgs{
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "invalid slack url",
			expected: notifyExpected{
				err:    true,
				errMsg: `error: (Slack Notifier) invalid SlackWebhookURL: parse "[REDACTED]"`,
			},
			args: notifyArgs{
				url: "https://{}hooks.slack.com/services/T00000000/B00000000/" +
					"XXXXXXXXXXXXXXXXXXXXXXXX",
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "the secret of the URL is not in the error",
			expected: notifyExpected{
				err: true, errMsg: "connection refused", errHasNot: "SECRETMARKER",
			},
			args: notifyArgs{url: targetUnreachable + "/services/T0/B0/SECRETMARKER-token", diff: notifier.DiffCache{}},
		},
		{
			name:     "a flag that cannot be described",
			expected: notifyExpected{textHas: notifier.ChangesUnavailable + ": impossible to describe changes"},
			args: notifyArgs{url: targetSink, statusCode: http.StatusOK, diff: notifier.DiffCache{
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTest: {Before: otherFlag{}, After: otherFlag{}},
				},
			}},
		},
		{
			name:     "a channel mention is escaped",
			expected: notifyExpected{textHas: "&lt;!channel&gt;", textHasNot: "<!channel>"},
			args:     notifyArgs{url: targetSink, statusCode: http.StatusOK, diff: ownerDiff("<!channel>")},
		},
		{
			name:     "an ampersand is escaped",
			expected: notifyExpected{textHas: "a &amp; b", textHasNot: "a & b"},
			args:     notifyArgs{url: targetSink, statusCode: http.StatusOK, diff: ownerDiff("a & b")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			checkNotify(t, &tt)
		})
	}
}

// otherFlag is a [flagdef.Flag] that DescribeChanges cannot describe.
type otherFlag struct{ flagdef.Flag }

// Internal says that the flag has no internal flag inside.
func (otherFlag) Internal() *flagdef.InternalFlag { return nil }

// ownerDiff is the update of a flag whose owner metadata becomes the value.
func ownerDiff(value string) notifier.DiffCache {
	return notifier.DiffCache{
		Updated: map[string]notifier.DiffUpdated{fixtures.FlagKeyTest: {
			Before: &flagdef.InternalFlag{},
			After:  &flagdef.InternalFlag{Metadata: &map[string]any{"owner": value}},
		}},
	}
}

// attachmentTexts returns the texts of the attachments of a Slack message, one per line.
func attachmentTexts(t *testing.T, body string) string {
	t.Helper()

	var msg struct {
		Attachments []struct {
			Text string `json:"text"`
		} `json:"attachments"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &msg, jsonkit.Lenient()))

	texts := make([]string, 0, len(msg.Attachments))
	for _, att := range msg.Attachments {
		texts = append(texts, att.Text)
	}

	return strings.Join(texts, "\n")
}

// checkNotify notifies the diff of the case and checks the error or the request the endpoint received.
func checkNotify(t *testing.T, tt *notifyCase) {
	t.Helper()

	sink := httpsink.New(t, tt.args.statusCode)

	target := tt.args.url

	switch {
	case target == targetSink:
		target = sink.URL
	case strings.HasPrefix(target, targetUnreachable):
		target = httpsink.Unreachable(t) + strings.TrimPrefix(target, targetUnreachable)
	}

	c := slacknotifier.Notifier{HTTPClient: testclient.New(t), SlackWebhookURL: target, Hostname: testHostname}

	err := c.Notify(t.Context(), tt.args.diff)
	if tt.expected.err {
		require.Error(t, err)
		require.ErrorContains(t, err, tt.expected.errMsg)

		if tt.expected.errHasNot != "" {
			assert.NotContains(t, err.Error(), tt.expected.errHasNot)
		}

		// the path of a webhook URL is its secret: only the scheme and the host are shown
		parsed, parseErr := url.Parse(target)
		if parseErr == nil && len(parsed.Path) > 1 {
			assert.NotContains(t, err.Error(), parsed.Path)
		}

		return
	}

	require.NoError(t, err)

	reqs := sink.Requests()
	require.Len(t, reqs, 1)

	assert.Equal(t, tt.expected.signature, reqs[0].Header.Get("X-Hub-Signature-256"))

	if tt.expected.bodyPath != "" {
		hostname := testHostname
		content, readErr := os.ReadFile(tt.expected.bodyPath)
		require.NoError(t, readErr)
		assert.JSONEq(t, strings.ReplaceAll(string(content), "{{hostname}}", hostname), reqs[0].Body)
	}

	if tt.expected.textHas != "" {
		text := attachmentTexts(t, reqs[0].Body)
		assert.Contains(t, text, tt.expected.textHas)

		if tt.expected.textHasNot != "" {
			assert.NotContains(t, text, tt.expected.textHasNot)
		}
	}
}
