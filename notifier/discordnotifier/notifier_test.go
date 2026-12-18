package discordnotifier_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/discordnotifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	versionOneOne = "1.1"
	// Discord API limits of one message.
	maxTitle       = 256
	maxDescription = 4096
	maxTotal       = 6000
	otherFlagType  = "discordnotifier_test.otherFlag"
	// targetSink and targetUnreachable stand for the URL of a local endpoint that answers, and of one that is gone.
	targetSink        = "sink"
	targetUnreachable = "unreachable"
)

type discordNotifyArgs struct {
	diff       notifier.DiffCache
	url        string
	statusCode int
}

type discordNotifyExpected struct {
	errMsg    string
	errHasNot string
	bodyPath  string
	signature string
	// wantLastLine is the last line of the description of the only embed.
	wantLastLine string
	// wantWhole and wantTruncated are the keys of the updated flags whose change list is complete, or cut.
	wantWhole     []string
	wantTruncated []string
	err           bool
}

type discordNotifyCase struct {
	name     string
	args     discordNotifyArgs
	expected discordNotifyExpected
}

func runDiscordNotifyCases(t *testing.T, tests []discordNotifyCase) {
	t.Helper()

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := httpsink.New(t, tt.args.statusCode)

			target := tt.args.url

			switch {
			case target == targetSink:
				target = sink.URL
			case strings.HasPrefix(target, targetUnreachable):
				target = httpsink.Unreachable(t) + strings.TrimPrefix(target, targetUnreachable)
			}

			hook := discordnotifier.Notifier{
				HTTPClient:        testclient.New(t),
				DiscordWebhookURL: target,
				Hostname:          testHostname,
			}

			err := hook.Notify(t.Context(), tt.args.diff)

			if tt.expected.err {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.expected.errMsg)

				if tt.expected.errHasNot != "" {
					assert.NotContains(t, err.Error(), tt.expected.errHasNot)
				}

				return
			}

			require.NoError(t, err)

			reqs := sink.Requests()
			require.Len(t, reqs, 1)
			assert.Equal(t, tt.expected.signature, reqs[0].Header.Get("X-Hub-Signature-256"))

			if tt.expected.bodyPath != "" {
				hostname := testHostname
				content, readFileErr := os.ReadFile(tt.expected.bodyPath)
				require.NoError(t, readFileErr)
				assert.JSONEq(t, strings.ReplaceAll(string(content), "{{hostname}}", hostname), reqs[0].Body)
			}

			checkEmbeds(t, reqs[0].Body, &tt.expected)
		})
	}
}

func discordGenericFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Rules: &[]flagdef.Rule{
			{
				Name:  new(fixtures.RuleOne),
				Query: new(fixtures.QueryKeyEqRandomKey),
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
		Version:     new(versionOneOne),
	}
}

func TestNotifier_Notify(t *testing.T) {
	t.Parallel()

	genericFlag := discordGenericFlag()

	runDiscordNotifyCases(t, []discordNotifyCase{
		{
			name: "should call webhook and have valid results",
			expected: discordNotifyExpected{
				bodyPath: "./testdata/should_call_webhook_and_have_valid_results.json",
			},
			args: discordNotifyArgs{
				url:        targetSink,
				statusCode: http.StatusOK,
				diff: notifier.DiffCache{
					Added: map[string]flagdef.Flag{
						"test-flag3": &flagdef.InternalFlag{
							Rules: &[]flagdef.Rule{
								{
									Name:  new(fixtures.RuleOne),
									Query: new(fixtures.QueryKeyEqRandomKey),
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
							Version:     new(versionOneOne),
							Metadata:    &map[string]any{notifier.UpdatedByMetadataKey: fixtures.UserJane},
						},
					},
					Deleted: map[string]flagdef.Flag{
						fixtures.FlagKeyTest: &flagdef.InternalFlag{
							Rules: &[]flagdef.Rule{
								{
									Name:  new(fixtures.RuleOne),
									Query: new(fixtures.QueryKeyEqRandomKey),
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
								Version:     new(versionOneOne),
								Metadata:    &map[string]any{notifier.UpdatedByMetadataKey: fixtures.UserJane},
							},
						},
					},
				},
			},
		},
		{
			name: "should not display all the flags if reached the limit of embeds",
			expected: discordNotifyExpected{
				bodyPath: "./testdata/should_call_webhook_and_have_valid_results_limit_max.json",
			},
			args: discordNotifyArgs{
				url:        targetSink,
				statusCode: http.StatusOK,
				diff: notifier.DiffCache{
					Added: map[string]flagdef.Flag{
						"test-flag3": genericFlag,
						"test-flag4": genericFlag,
						"test-flag5": genericFlag,
						"test-flag6": genericFlag,
					},
					Deleted: map[string]flagdef.Flag{
						fixtures.FlagKeyTest: genericFlag,
						"test-flag1":         genericFlag,
						"test-flag2":         genericFlag,
						"test-flag7":         genericFlag,
						"test-flag8":         genericFlag,
						"test-flag9":         genericFlag,
						"test-flag10":        genericFlag,
					},
				},
			},
		},

		{
			name: "should err if http code is superior to 399",
			expected: discordNotifyExpected{
				err:    true,
				errMsg: "error: (Discord Notifier) webhook call failed with statusCode = 400",
			},
			args: discordNotifyArgs{
				url:        targetSink,
				statusCode: http.StatusBadRequest,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "should err if error while calling webhook",
			expected: discordNotifyExpected{
				err:    true,
				errMsg: "error: (Discord Notifier) error calling webhook: ",
			},
			args: discordNotifyArgs{
				url:        targetUnreachable,
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "missing discord url",
			expected: discordNotifyExpected{
				err:    true,
				errMsg: "error: (Discord Notifier) invalid notifier configuration, no DiscordWebhookURL provided",
			},
			args: discordNotifyArgs{
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name: "invalid discord url",
			expected: discordNotifyExpected{
				err:    true,
				errMsg: `error: (Discord Notifier) invalid DiscordWebhookURL: parse "[REDACTED]"`,
			},
			args: discordNotifyArgs{
				url:        "https://{}discord.com/api/webhooks/000000000000000000/XXXXXXXXXXXXXXXXXXXXXXXX",
				statusCode: http.StatusOK,
				diff:       notifier.DiffCache{},
			},
		},
		{
			name:     "the secret of the URL is not in the error",
			expected: discordNotifyExpected{err: true, errMsg: "connection refused", errHasNot: "SECRETMARKER"},
			args: discordNotifyArgs{
				url: targetUnreachable + "/api/webhooks/1/SECRETMARKER-token", diff: notifier.DiffCache{},
			},
		},
		{
			name: "a flag that cannot be described",
			expected: discordNotifyExpected{wantLastLine: notifier.ChangesUnavailable +
				": impossible to describe changes between flags of type " + otherFlagType + " and " + otherFlagType},
			args: discordNotifyArgs{url: targetSink, statusCode: http.StatusOK, diff: notifier.DiffCache{
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTest: {Before: otherFlag{}, After: otherFlag{}},
				},
			}},
		},
		{
			name:     "every change below the limits is listed",
			expected: discordNotifyExpected{wantLastLine: "• Metadata `key02` added: `\"x\"`"},
			args:     discordNotifyArgs{url: targetSink, statusCode: http.StatusOK, diff: updatedDiff("flag", 3, 1)},
		},
		{
			name:     "the number of changes is capped",
			expected: discordNotifyExpected{wantLastLine: "…and 10 more changes"},
			args:     discordNotifyArgs{url: targetSink, statusCode: http.StatusOK, diff: updatedDiff("flag", 60, 1)},
		},
		{
			name:     "the description stays within its length",
			expected: discordNotifyExpected{wantLastLine: "…and 23 more changes"},
			args:     discordNotifyArgs{url: targetSink, statusCode: http.StatusOK, diff: updatedDiff("flag", 40, 200)},
		},
		{
			name:     "lists that fit are kept whole",
			expected: discordNotifyExpected{wantWhole: []string{"a", "b"}},
			args: discordNotifyArgs{url: targetSink, statusCode: http.StatusOK, diff: updatedDiffs(map[string][2]int{
				"a": {3, 10}, "b": {3, 10},
			})},
		},
		{
			name:     "long lists are cut to fit the total length",
			expected: discordNotifyExpected{wantTruncated: []string{"a", "b", "c"}},
			args: discordNotifyArgs{url: targetSink, statusCode: http.StatusOK, diff: updatedDiffs(map[string][2]int{
				"a": {40, 200}, "b": {40, 200}, "c": {40, 200},
			})},
		},
		{
			name: "short lists stay whole and the long ones are cut",
			expected: discordNotifyExpected{
				wantWhole: []string{"small"}, wantTruncated: []string{"big1", "big2"},
			},
			args: discordNotifyArgs{url: targetSink, statusCode: http.StatusOK, diff: updatedDiffs(map[string][2]int{
				"small": {3, 10}, "big1": {40, 200}, "big2": {40, 200},
			})},
		},
		{
			name:     "a title over the limit is shortened",
			expected: discordNotifyExpected{wantWhole: []string{strings.Repeat("k", 300)}},
			args: discordNotifyArgs{
				url: targetSink, statusCode: http.StatusOK, diff: updatedDiff(strings.Repeat("k", 300), 1, 10),
			},
		},
	})
}

// otherFlag is a [flagdef.Flag] that DescribeChanges cannot describe.
type otherFlag struct{ flagdef.Flag }

// Internal says that the flag has no internal flag inside.
func (otherFlag) Internal() *flagdef.InternalFlag { return nil }

// updatedDiff is one flag whose metadata gains changes keys of valueLength characters.
func updatedDiff(key string, changes, valueLength int) notifier.DiffCache {
	after := map[string]any{}
	for i := range changes {
		after[fmt.Sprintf("key%02d", i)] = strings.Repeat("x", valueLength)
	}

	return notifier.DiffCache{Updated: map[string]notifier.DiffUpdated{key: {
		Before: &flagdef.InternalFlag{Metadata: &map[string]any{}},
		After:  &flagdef.InternalFlag{Metadata: &after},
	}}}
}

// updatedDiffs is updatedDiff for several flags, each given as {changes, valueLength}.
func updatedDiffs(flags map[string][2]int) notifier.DiffCache {
	updated := map[string]notifier.DiffUpdated{}
	for key, size := range flags {
		updated[key] = updatedDiff(key, size[0], size[1]).Updated[key]
	}

	return notifier.DiffCache{Updated: updated}
}

// checkEmbeds checks the embeds of a message against the limits of Discord, and the lists the case expects.
func checkEmbeds(t *testing.T, body string, want *discordNotifyExpected) {
	t.Helper()

	var msg struct {
		Embeds []struct {
			Title       string `json:"title"`
			Description string `json:"description"`
		} `json:"embeds"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &msg, jsonkit.Lenient()))

	total := 0

	for _, e := range msg.Embeds {
		assert.LessOrEqual(t, utf8.RuneCountInString(e.Title), maxTitle)
		assert.LessOrEqual(t, utf8.RuneCountInString(e.Description), maxDescription)
		total += utf8.RuneCountInString(e.Title) + utf8.RuneCountInString(e.Description)
	}

	assert.LessOrEqual(t, total, maxTotal)

	if want.wantLastLine != "" {
		require.Len(t, msg.Embeds, 1)

		lines := strings.Split(msg.Embeds[0].Description, "\n")
		assert.Equal(t, want.wantLastLine, lines[len(lines)-1])
	}

	description := func(key string) string {
		prefix := string([]rune(fmt.Sprintf("✏️ Flag %q", key))[:min(len(key)+9, maxTitle-1)])
		for _, e := range msg.Embeds {
			if strings.HasPrefix(e.Title, prefix) {
				return e.Description
			}
		}

		require.Fail(t, "no embed for "+key)

		return ""
	}

	for _, key := range want.wantWhole {
		assert.NotContains(t, description(key), "more changes")
	}

	for _, key := range want.wantTruncated {
		assert.Contains(t, description(key), "more changes")
	}
}
