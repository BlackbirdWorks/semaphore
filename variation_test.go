package semaphore_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	yamlv3 "gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/exporter/logsexporter"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	envKey                       = "env"
	boolVariationDetails         = "BoolVariationDetails"
	callVariationBeforeInit      = "Call variation before init of SDK"
	defaultNotkey                = "default-notkey"
	disableFlag                  = "disable-flag"
	getDefaultValueIf            = "Get default value if flag disable"
	getDefaultValueRule          = "Get default value, rule not apply"
	getDefaultValueWhen          = "Get default value, when rule apply and not right type"
	getDefaultValueWith          = "Get default value with key not exist"
	getErrorWhenCache            = "Get error when cache not init"
	getFalseValueRule            = "Get false value, rule apply"
	getSdkDefaultValue           = "Get sdk default value if offline"
	getTrueValueRule             = "Get true value, rule apply"
	intVariation                 = "IntVariation"
	jsonArrayVariation           = "JSONArrayVariation"
	jsonArrayVariationGotV       = "JSONArrayVariation() got = %v, want %v"
	keyNotExist                  = "key-not-exist"
	noExportedLog                = "No exported log"
	randomKeySsssOne             = "random-key-ssss1"
	staging                      = "staging"
	test123                      = "test123"
	testTwo                      = "test2"
	testThree                    = "test3"
	logDisableFlagBool           = `user="random-key", flag="disable-flag", value="true", variation="SdkDefault"`
	logKeyNotExistFloat          = `user="random-key", flag="key-not-exist", value="118.12", variation="SdkDefault"`
	logKeyNotExistArray          = `user="random-key", flag="key-not-exist", value="[toto]", variation="SdkDefault"`
	logKeyNotExistBool           = `user="random-key", flag="key-not-exist", value="true", variation="SdkDefault"`
	logTestFlagInt               = `user="random-key", flag="test-flag", value="120", variation="True"`
	logTestFlagBool              = `user="random-key", flag="test-flag", value="true", variation="True"`
	userRandomKeySsss            = `user="random-key-ssss1", flag="test-flag", value="false", variation="False"`
	userUserKeyFlagKey           = "user=\"{{ .UserKey}}\", flag=\"{{ .Key}}\", "
	valueValueVariationVariation = "value=\"{{ .Value}}\", variation=\"{{ .Variation}}\""
	yamlFormat                   = "YAML"
)

var (
	errImpossibleToReadThe = errors.New("impossible to read the toggle before the initialisation")
	errFlagKeyNotExist     = errors.New("flag [key-not-exist] does not exists")
)

// flagSource is what a row gives the client: the flag stored under the row's key, or no flag at all when err is set
// (the key is then not in the flag set, as when the flag does not exist).
type flagSource struct {
	flag *flagdef.InternalFlag
	err  error
}

// disabledFlag is a valid flag (it has a variation and a default rule) that is switched off.
func disabledFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations:  &map[string]*any{fixtures.VarTrue: new(any(true))},
		DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VarTrue)},
		Disable:     new(true),
	}
}

func newFlagSource(flg *flagdef.InternalFlag, err error) flagSource {
	return flagSource{flag: flg, err: err}
}

// staticRetriever returns the same flag file on every call.
type staticRetriever struct {
	content []byte
}

func (r staticRetriever) Retrieve(_ context.Context) ([]byte, error) { return r.content, nil }

type variationArgs[T any] struct {
	defaultValue  T
	evaluationCtx ffcontext.Context
	cacheMock     flagSource
	flagKey       string
	offline       bool
	disableInit   bool
}

type variationCase[T any, R any] struct {
	name        string
	expectedLog string
	want        R
	args        variationArgs[T]
	wantErr     bool
}

// assertExpectedLog asserts that the logs exporter wrote a line containing expectedLog. The events are flushed by
// the client's Close, which the caller has run, so the lines are in the observer already. With an empty expectedLog
// it asserts that no evaluation event was exported.
func assertExpectedLog(t *testing.T, logs *slogutil.ObservedLogs, expectedLog string) {
	t.Helper()

	events := logs.FilterMessage("feature event").All()

	if expectedLog == "" {
		assert.Empty(t, events, "no evaluation event is exported")

		return
	}

	got := make([]string, 0, len(events))

	for _, entry := range events {
		got = append(got, fmt.Sprint(entry.ContextMap()["event"]))
	}

	assert.True(t, slices.ContainsFunc(got, func(line string) bool { return strings.Contains(line, expectedLog) }),
		"no log line containing %q was exported, got %q", expectedLog, got)
}

// newVariationTestClient builds the client through New. The flag of the source is served under flagKey by a
// retriever; the evaluation events go to a logs exporter that writes into the returned logs once the client is closed.
func newVariationTestClient(
	t *testing.T,
	flagKey string,
	src flagSource,
	offline bool,
) (*semaphore.Client, *slogutil.ObservedLogs) {
	t.Helper()

	flags := map[string]*flagdef.InternalFlag{}
	if src.err == nil {
		flags[flagKey] = src.flag
	}

	content, err := yamlv3.Marshal(flags)
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelInfo)

	client, err := semaphore.New(&semaphore.Config{
		PollingInterval: time.Hour,
		FileFormat:      yamlFormat,
		Retriever:       staticRetriever{content: content},
		LeveledLogger:   logger,
		Offline:         offline,
		DataExporter: semaphore.DataExporter{
			Exporter:      &logsexporter.Exporter{LogFormat: userUserKeyFlagKey + valueValueVariationVariation},
			FlushInterval: time.Hour,
		},
	})
	require.NoError(t, err)

	return client, logs
}

func runVariationTests[T any, R any](
	t *testing.T,
	label string,
	evalFn func(*semaphore.Client, string, ffcontext.Context, T) (R, error),
	tests []variationCase[T, R],
) {
	t.Helper()

	runVariationWithCheck(t, label, evalFn, func(t *testing.T, want, got R) {
		t.Helper()
		assert.Equal(t, want, got, "%s() got = %v, want %v", label, got, want)
	}, tests)
}

// runVariationWithCheck runs every row against a client built through New (a nil client when the row says the
// SDK is not initialised). The error and the result are compared for every row, an error row included.
func runVariationWithCheck[T any, R any](
	t *testing.T,
	label string,
	evalFn func(*semaphore.Client, string, ffcontext.Context, T) (R, error),
	assertGot func(t *testing.T, want, got R),
	tests []variationCase[T, R],
) {
	t.Helper()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				client *semaphore.Client
				logs   *slogutil.ObservedLogs
			)

			if !tt.args.disableInit {
				client, logs = newVariationTestClient(t, tt.args.flagKey, tt.args.cacheMock, tt.args.offline)
			}

			got, err := evalFn(client, tt.args.flagKey, tt.args.evaluationCtx, tt.args.defaultValue)

			if client != nil {
				client.Close()
				assertExpectedLog(t, logs, tt.expectedLog)
			}

			if tt.wantErr {
				require.Error(t, err, "%s() error = %v, wantErr %v", label, err, tt.wantErr)
			} else {
				require.NoError(t, err, "%s() error = %v, wantErr %v", label, err, tt.wantErr)
			}

			assertGot(t, tt.want, got)
		})
	}
}

func TestClient_BoolVariation(t *testing.T) {
	t.Parallel()

	type args = variationArgs[bool]

	runVariationTests(t, "BoolVariation", (*semaphore.Client).BoolVariation, []variationCase[bool, bool]{
		{
			name: callVariationBeforeInit,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  false,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VarTrue:  new(any(true)),
						fixtures.VarFalse: new(any(false)),
					},
					Rules: &[]flagdef.Rule{{
						Query:       new(fixtures.QueryKeyEqKey),
						Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
					},
					BucketingKey: nil,
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.VarFalse),
					},
				}, nil),
				disableInit: true,
			},
			want:    false,
			wantErr: true,
		},
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want:        true,
			wantErr:     false,
			expectedLog: logDisableFlagBool,
		},
		{
			name: getErrorWhenCache,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errImpossibleToReadThe),
			},
			want:        true,
			wantErr:     true,
			expectedLog: logKeyNotExistBool,
		},
		{
			name: getDefaultValueWith,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errFlagKeyNotExist,
				),
			},
			want:        true,
			wantErr:     true,
			expectedLog: logKeyNotExistBool,
		},
		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(true)),
						fixtures.VariationFalse:   new(any(false)),
						fixtures.VariationTrue:    new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        true,
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="true", variation="Default"`,
		},
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        true,
			wantErr:     false,
			expectedLog: logTestFlagBool,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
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
				}, nil),
			},
			want:        false,
			wantErr:     false,
			expectedLog: userRandomKeySsss,
		},
		{
			name: getDefaultValueWhen,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        true,
			wantErr:     true,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="true", variation="SdkDefault"`,
		},
		{
			name: noExportedLog,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
					TrackEvents: new(false),
				}, nil),
			},
			want:        true,
			wantErr:     false,
			expectedLog: "",
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  false,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want:        false,
			wantErr:     false,
			expectedLog: "",
		},
	})
}

func boolDetailsRows() []variationCase[bool, model.VariationResult[bool]] {
	type args = variationArgs[bool]

	return []variationCase[bool, model.VariationResult[bool]]{
		{
			name: callVariationBeforeInit,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  false,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VarTrue:  new(any(true)),
						fixtures.VarFalse: new(any(false)),
					},
					Rules: &[]flagdef.Rule{{
						Query:       new(fixtures.QueryKeyEqKey),
						Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
					},
					BucketingKey: nil,
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.VarFalse),
					},
				}, nil),
				disableInit: true,
			},
			want: model.VariationResult[bool]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeProviderNotReady,
				Value:         false,
				TrackEvents:   false,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr: true,
		},
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[bool]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDisabled,
				Value:         true,
				TrackEvents:   true,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: logDisableFlagBool,
		},
		{
			name: getErrorWhenCache,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errImpossibleToReadThe),
			},
			want: model.VariationResult[bool]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         true,
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: logKeyNotExistBool,
		},
		{
			name: getDefaultValueWith,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errFlagKeyNotExist,
				),
			},
			want: model.VariationResult[bool]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         true,
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: logKeyNotExistBool,
		},
		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(true)),
						fixtures.VariationFalse:   new(any(false)),
						fixtures.VariationTrue:    new(any(true)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: fixtures.VariationDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDefault,
				Value:         true,
				TrackEvents:   true,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="true", variation="Default"`,
		},
	}
}

func boolDetailsRuleMetadataRows() []variationCase[bool, model.VariationResult[bool]] {
	type args = variationArgs[bool]

	return []variationCase[bool, model.VariationResult[bool]]{
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatch,
				Value:         true,
				TrackEvents:   true,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: logTestFlagBool,
		},
		{
			name: "Get rule name on metadata, rule apply",
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatch,
				Value:         true,
				TrackEvents:   true,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: logTestFlagBool,
		},
		{
			name: "Get no rule name on metadata, rule apply has not name",
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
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
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatch,
				Value:         true,
				TrackEvents:   true,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: logTestFlagBool,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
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
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: fixtures.VariationFalse,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatchSplit,
				Value:         false,
				TrackEvents:   true,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: userRandomKeySsss,
		},
	}
}

func boolDetailsFallbackRows() []variationCase[bool, model.VariationResult[bool]] {
	type args = variationArgs[bool]

	return []variationCase[bool, model.VariationResult[bool]]{
		{
			name: getDefaultValueWhen,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeTypeMismatch,
				Value:         true,
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="true", variation="SdkDefault"`,
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  false,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[bool]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonOffline,
				Value:         false,
				TrackEvents:   false,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: "",
		},
		{
			name: "Evaluation without targetingKey: success",
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(""),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						"on":                  new(any(true)),
						fixtures.VariationOff: new(any(false)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new("on"),
					},
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: "on",
				Failed:        false,
				Reason:        flagdef.ReasonStatic,
				Value:         true,
				TrackEvents:   true,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="", flag="test-flag", value="true", variation="on"`,
		},
		{
			name: "Evaluation without targetingKey: fail because flag requires bucketing",
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(""),
				defaultValue:  false,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						"on":                  new(any(true)),
						fixtures.VariationOff: new(any(false)),
					},
					DefaultRule: &flagdef.Rule{
						Percentages: &map[string]float64{
							"on":                  100,
							fixtures.VariationOff: 0,
						},
					},
				}, nil),
			},
			want: model.VariationResult[bool]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeTargetingKeyMissing,
				ErrorDetails:  "Error: Empty targeting key",
				Value:         false,
				TrackEvents:   true,
				Cacheable:     false,
				Version:       "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="", flag="test-flag", value="false", variation="SdkDefault"`,
		},
	}
}

func TestClient_BoolVariationDetails(t *testing.T) {
	t.Parallel()

	runVariationTests(
		t,
		boolVariationDetails,
		(*semaphore.Client).BoolVariationDetails,
		slices.Concat(
			boolDetailsRows(),
			boolDetailsRuleMetadataRows(),
			boolDetailsFallbackRows(),
		),
	)
}

func TestClient_Float64Variation(t *testing.T) {
	t.Parallel()

	type args = variationArgs[float64]

	assertFloat64 := func(t *testing.T, want, got float64) {
		t.Helper()
		assert.InDelta(t, want, got, 0, "Float64Variation() got = %v, want %v", got, want)
	}
	runVariationWithCheck(
		t,
		"Float64Variation",
		(*semaphore.Client).Float64Variation,
		assertFloat64,
		[]variationCase[float64, float64]{
			{
				name: callVariationBeforeInit,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  123.3,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Variations: &map[string]*any{
							fixtures.VarTrue:  new(any(true)),
							fixtures.VarFalse: new(any(false)),
						},
						Rules: &[]flagdef.Rule{{
							Query:       new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
						},
						BucketingKey: nil,
						DefaultRule: &flagdef.Rule{
							VariationResult: new(fixtures.VarFalse),
						},
					}, nil),
					disableInit: true,
				},
				want:    123.3,
				wantErr: true,
			},
			{
				name: getDefaultValueIf,
				args: args{
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  120.12,
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want:        120.12,
				wantErr:     false,
				expectedLog: `user="random-key", flag="disable-flag", value="120.12", variation="SdkDefault"`,
			},
			{
				name: getErrorWhenCache,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  118.12,
					cacheMock: newFlagSource(
						&flagdef.InternalFlag{},
						errImpossibleToReadThe),
				},
				want:        118.12,
				wantErr:     true,
				expectedLog: logKeyNotExistFloat,
			},
			{
				name: getDefaultValueWith,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  118.12,
					cacheMock: newFlagSource(
						&flagdef.InternalFlag{},
						errFlagKeyNotExist,
					),
				},
				want:        118.12,
				wantErr:     true,
				expectedLog: logKeyNotExistFloat,
			},
			{
				name: getDefaultValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  118.12,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.QueryKeyEqKey),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 0,
									fixtures.VariationTrue:  100,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(119.12)),
							fixtures.VariationFalse:   new(any(121.12)),
							fixtures.VariationTrue:    new(any(120.12)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        119.12,
				wantErr:     false,
				expectedLog: `user="random-key", flag="test-flag", value="119.12", variation="Default"`,
			},
			{
				name: getTrueValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
					defaultValue:  118.12,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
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
							fixtures.VariationDefault: new(any(119.12)),
							fixtures.VariationFalse:   new(any(121.12)),
							fixtures.VariationTrue:    new(any(120.12)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        120.12,
				wantErr:     false,
				expectedLog: `user="random-key", flag="test-flag", value="120.12", variation="True"`,
			},
			{
				name: getFalseValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(randomKeySsssOne),
					defaultValue:  118.12,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.AnonymousEqTrue),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 90,
									fixtures.VariationTrue:  10,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(119.12)),
							fixtures.VariationFalse:   new(any(121.12)),
							fixtures.VariationTrue:    new(any(120.12)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        121.12,
				wantErr:     false,
				expectedLog: `user="random-key-ssss1", flag="test-flag", value="121.12", variation="False"`,
			},
			{
				name: getDefaultValueWhen,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
					defaultValue:  118.12,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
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
							fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
							fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
							fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        118.12,
				wantErr:     true,
				expectedLog: `user="random-key-ssss1", flag="test-flag", value="118.12", variation="SdkDefault"`,
			},
			{
				name: noExportedLog,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
					defaultValue:  118.12,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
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
							fixtures.VariationDefault: new(any(119.12)),
							fixtures.VariationFalse:   new(any(121.12)),
							fixtures.VariationTrue:    new(any(120.12)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
						TrackEvents: new(false),
					}, nil),
				},
				want:        120.12,
				wantErr:     false,
				expectedLog: "",
			},
			{
				name: getSdkDefaultValue,
				args: args{
					offline:       true,
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  118.12,
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want:        118.12,
				wantErr:     false,
				expectedLog: "",
			},
		})
}

func float64DetailsRows() []variationCase[float64, model.VariationResult[float64]] {
	type args = variationArgs[float64]

	return []variationCase[float64, model.VariationResult[float64]]{
		{
			name: callVariationBeforeInit,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  123.3,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VarTrue:  new(any(true)),
						fixtures.VarFalse: new(any(false)),
					},
					Rules: &[]flagdef.Rule{{
						Query:       new(fixtures.QueryKeyEqKey),
						Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
					},
					BucketingKey: nil,
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.VarFalse),
					},
				}, nil),
				disableInit: true,
			},
			want: model.VariationResult[float64]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeProviderNotReady,
				Value:         123.3,
				TrackEvents:   false,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr: true,
		},
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  120.12,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[float64]{
				Value:         120.12,
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDisabled,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="disable-flag", value="120.12", variation="SdkDefault"`,
		},
		{
			name: getErrorWhenCache,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  118.12,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errImpossibleToReadThe),
			},
			want: model.VariationResult[float64]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         118.12,
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: logKeyNotExistFloat,
		},
		{
			name: getDefaultValueWith,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  118.12,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errFlagKeyNotExist,
				),
			},
			want: model.VariationResult[float64]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         118.12,
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: logKeyNotExistFloat,
		},
	}
}

func float64DetailsMoreRows() []variationCase[float64, model.VariationResult[float64]] {
	type args = variationArgs[float64]

	return []variationCase[float64, model.VariationResult[float64]]{
		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  118.12,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(119.12)),
						fixtures.VariationFalse:   new(any(121.12)),
						fixtures.VariationTrue:    new(any(120.12)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[float64]{
				Value:         119.12,
				TrackEvents:   true,
				VariationType: fixtures.VariationDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDefault,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="119.12", variation="Default"`,
		},
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  118.12,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(119.12)),
						fixtures.VariationFalse:   new(any(121.12)),
						fixtures.VariationTrue:    new(any(120.12)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[float64]{
				Value:         120.12,
				TrackEvents:   true,
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatch,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="120.12", variation="True"`,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  118.12,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(119.12)),
						fixtures.VariationFalse:   new(any(121.12)),
						fixtures.VariationTrue:    new(any(120.12)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[float64]{
				Value:         121.12,
				TrackEvents:   true,
				VariationType: fixtures.VariationFalse,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatchSplit,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="121.12", variation="False"`,
		},
		{
			name: getDefaultValueWhen,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
				defaultValue:  118.12,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[float64]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeTypeMismatch,
				Value:         118.12,
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="118.12", variation="SdkDefault"`,
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  118.12,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[float64]{
				Value:         118.12,
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonOffline,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: "",
		},
	}
}

func TestClient_Float64VariationDetails(t *testing.T) {
	t.Parallel()

	runVariationTests(
		t,
		"Float64VariationDetails",
		(*semaphore.Client).Float64VariationDetails,
		slices.Concat(float64DetailsRows(), float64DetailsMoreRows()),
	)
}

func TestClient_JSONArrayVariation(t *testing.T) {
	t.Parallel()

	type args = variationArgs[[]any]

	assertJSONArray := func(t *testing.T, want, got []any) {
		t.Helper()
		assert.Equal(t, want, got, jsonArrayVariationGotV, got, want)
	}
	runVariationWithCheck(
		t,
		jsonArrayVariation,
		(*semaphore.Client).JSONArrayVariation,
		assertJSONArray,
		[]variationCase[[]any, []any]{
			{
				name: callVariationBeforeInit,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  []any{},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Variations: &map[string]*any{
							fixtures.VarTrue:  new(any(true)),
							fixtures.VarFalse: new(any(false)),
						},
						Rules: &[]flagdef.Rule{{
							Query:       new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
						},
						BucketingKey: nil,
						DefaultRule: &flagdef.Rule{
							VariationResult: new(fixtures.VarFalse),
						},
					}, nil),
					disableInit: true,
				},
				want:    []any{},
				wantErr: true,
			},
			{
				name: getDefaultValueIf,
				args: args{
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want:        []any{fixtures.PlaceholderToto},
				wantErr:     false,
				expectedLog: `user="random-key", flag="disable-flag", value="[toto]", variation="SdkDefault"`,
			},
			{
				name: getErrorWhenCache,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock: newFlagSource(
						&flagdef.InternalFlag{},
						errImpossibleToReadThe),
				},
				want:        []any{fixtures.PlaceholderToto},
				wantErr:     true,
				expectedLog: logKeyNotExistArray,
			},
			{
				name: getDefaultValueWith,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock: newFlagSource(
						&flagdef.InternalFlag{},
						errFlagKeyNotExist,
					),
				},
				want:        []any{fixtures.PlaceholderToto},
				wantErr:     true,
				expectedLog: logKeyNotExistArray,
			},
			{
				name: getDefaultValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.QueryKeyEqKey),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 0,
									fixtures.VariationTrue:  100,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any([]any{fixtures.FlagsetDefault})),
							fixtures.VariationTrue:    new(any([]any{fixtures.TrueLiteral})),
							fixtures.VariationFalse:   new(any([]any{fixtures.FalseLiteral})),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        []any{fixtures.FlagsetDefault},
				wantErr:     false,
				expectedLog: `user="random-key", flag="test-flag", value="[default]", variation="Default"`,
			},
			{
				name: getTrueValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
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
							fixtures.VariationDefault: new(any([]any{fixtures.FlagsetDefault})),
							fixtures.VariationTrue:    new(any([]any{fixtures.TrueLiteral})),
							fixtures.VariationFalse:   new(any([]any{fixtures.FalseLiteral})),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        []any{fixtures.TrueLiteral},
				wantErr:     false,
				expectedLog: `user="random-key", flag="test-flag", value="[true]", variation="True"`,
			},
			{
				name: getFalseValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(randomKeySsssOne),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any([]any{fixtures.FlagsetDefault})),
							fixtures.VariationTrue:    new(any([]any{fixtures.TrueLiteral})),
							fixtures.VariationFalse:   new(any([]any{fixtures.FalseLiteral})),
						},
						DefaultRule: &flagdef.Rule{
							Name: new(fixtures.RuleDefault),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
							},
						},
					}, nil),
				},
				want:        []any{fixtures.FalseLiteral},
				wantErr:     false,
				expectedLog: `user="random-key-ssss1", flag="test-flag", value="[false]", variation="False"`,
			},
			{
				name: getDefaultValueWhen,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.QueryKeyEqKey),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 0,
									fixtures.VariationTrue:  100,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
							fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
							fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        []any{fixtures.PlaceholderToto},
				wantErr:     true,
				expectedLog: `user="random-key-ssss1", flag="test-flag", value="[toto]", variation="SdkDefault"`,
			},
			{
				name: noExportedLog,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any([]any{fixtures.FlagsetDefault})),
							fixtures.VariationTrue:    new(any([]any{fixtures.TrueLiteral})),
							fixtures.VariationFalse:   new(any([]any{fixtures.FalseLiteral})),
						},
						DefaultRule: &flagdef.Rule{
							Name: new(fixtures.RuleDefault),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
						TrackEvents: new(false),
					}, nil),
				},
				want:        []any{fixtures.TrueLiteral},
				wantErr:     false,
				expectedLog: "",
			},
			{
				name: getSdkDefaultValue,
				args: args{
					offline:       true,
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  []any{fixtures.PlaceholderToto},
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want:        []any{fixtures.PlaceholderToto},
				wantErr:     false,
				expectedLog: "",
			},
		})
}

func jsonArrayDetailsRows() []variationCase[[]any, model.VariationResult[[]any]] {
	type args = variationArgs[[]any]

	return []variationCase[[]any, model.VariationResult[[]any]]{
		{
			name: callVariationBeforeInit,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  []any{},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VarTrue:  new(any(true)),
						fixtures.VarFalse: new(any(false)),
					},
					Rules: &[]flagdef.Rule{{
						Query:       new(fixtures.QueryKeyEqKey),
						Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
					},
					BucketingKey: nil,
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.VarFalse),
					},
				}, nil),
				disableInit: true,
			},
			want: model.VariationResult[[]any]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeProviderNotReady,
				Value:         []any{},
				TrackEvents:   false,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr: true,
		},
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[[]any]{
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDisabled,
				Value:         []any{fixtures.PlaceholderToto},
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="disable-flag", value="[toto]", variation="SdkDefault"`,
		},
		{
			name: getErrorWhenCache,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errImpossibleToReadThe),
			},
			want: model.VariationResult[[]any]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         []any{fixtures.PlaceholderToto},
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: logKeyNotExistArray,
		},
		{
			name: getDefaultValueWith,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errFlagKeyNotExist,
				),
			},
			want: model.VariationResult[[]any]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         []any{fixtures.PlaceholderToto},
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: logKeyNotExistArray,
		},
	}
}

func jsonArrayDetailsMoreRows() []variationCase[[]any, model.VariationResult[[]any]] {
	type args = variationArgs[[]any]

	return []variationCase[[]any, model.VariationResult[[]any]]{
		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any([]any{fixtures.FlagsetDefault})),
						fixtures.VariationTrue:    new(any([]any{fixtures.TrueLiteral})),
						fixtures.VariationFalse:   new(any([]any{fixtures.FalseLiteral})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[[]any]{
				TrackEvents:   true,
				VariationType: fixtures.VariationDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDefault,
				Value:         []any{fixtures.FlagsetDefault},
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="[default]", variation="Default"`,
		},
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any([]any{fixtures.FlagsetDefault})),
						fixtures.VariationTrue:    new(any([]any{fixtures.TrueLiteral})),
						fixtures.VariationFalse:   new(any([]any{fixtures.FalseLiteral})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[[]any]{
				TrackEvents:   true,
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatch,
				Value:         []any{fixtures.TrueLiteral},
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="[true]", variation="True"`,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any([]any{fixtures.FlagsetDefault})),
						fixtures.VariationTrue:    new(any([]any{fixtures.TrueLiteral})),
						fixtures.VariationFalse:   new(any([]any{fixtures.FalseLiteral})),
					},
					DefaultRule: &flagdef.Rule{
						Name: new(fixtures.RuleDefault),
						Percentages: &map[string]float64{
							fixtures.VariationFalse: 90,
							fixtures.VariationTrue:  10,
						},
					},
				}, nil),
			},
			want: model.VariationResult[[]any]{
				TrackEvents:   true,
				VariationType: fixtures.VariationFalse,
				Failed:        false,
				Reason:        flagdef.ReasonSplit,
				Value:         []any{fixtures.FalseLiteral},
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="[false]", variation="False"`,
		},
		{
			name: getDefaultValueWhen,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[[]any]{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeTypeMismatch,
				Value:         []any{fixtures.PlaceholderToto},
				TrackEvents:   true,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="[toto]", variation="SdkDefault"`,
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  []any{fixtures.PlaceholderToto},
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[[]any]{
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonOffline,
				Value:         []any{fixtures.PlaceholderToto},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: "",
		},
	}
}

func TestClient_JSONArrayVariationDetails(t *testing.T) {
	t.Parallel()

	runVariationTests(
		t,
		jsonArrayVariation,
		(*semaphore.Client).JSONArrayVariationDetails,
		slices.Concat(jsonArrayDetailsRows(), jsonArrayDetailsMoreRows()),
	)
}

func TestClient_JSONVariation(t *testing.T) {
	t.Parallel()

	type args = variationArgs[map[string]any]

	runVariationTests(
		t,
		"JSONVariation",
		(*semaphore.Client).JSONVariation,
		[]variationCase[map[string]any, map[string]any]{
			{
				name: callVariationBeforeInit,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  map[string]any{},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Variations: &map[string]*any{
							fixtures.VarTrue:  new(any(true)),
							fixtures.VarFalse: new(any(false)),
						},
						Rules: &[]flagdef.Rule{{
							Query:       new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
						},
						BucketingKey: nil,
						DefaultRule: &flagdef.Rule{
							VariationResult: new(fixtures.VarFalse),
						},
					}, nil),
					disableInit: true,
				},
				want:    map[string]any{},
				wantErr: true,
			},
			{
				name: getDefaultValueIf,
				args: args{
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want:        map[string]any{defaultNotkey: true},
				wantErr:     false,
				expectedLog: `user="random-key", flag="disable-flag", value="map[default-notkey:true]", variation="SdkDefault"`,
			},
			{
				name: getErrorWhenCache,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock: newFlagSource(
						&flagdef.InternalFlag{},
						errImpossibleToReadThe),
				},
				want:        map[string]any{defaultNotkey: true},
				wantErr:     true,
				expectedLog: `user="random-key", flag="key-not-exist", value="map[default-notkey:true]", variation="SdkDefault"`,
			},
			{
				name: getDefaultValueWith,
				args: args{
					flagKey:       keyNotExist,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock: newFlagSource(
						&flagdef.InternalFlag{},
						errFlagKeyNotExist,
					),
				},
				want:        map[string]any{defaultNotkey: true},
				wantErr:     true,
				expectedLog: `user="random-key", flag="key-not-exist", value="map[default-notkey:true]", variation="SdkDefault"`,
			},
			{
				name: getDefaultValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.QueryKeyEqKey),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 0,
									fixtures.VariationTrue:  100,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(map[string]any{fixtures.FlagsetDefault: true})),
							fixtures.VariationTrue:    new(any(map[string]any{fixtures.TrueLiteral: true})),
							fixtures.VariationFalse:   new(any(map[string]any{fixtures.FalseLiteral: true})),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        map[string]any{fixtures.FlagsetDefault: true},
				wantErr:     false,
				expectedLog: `user="random-key", flag="test-flag", value="map[default:true]", variation="Default"`,
			},
			{
				name: getTrueValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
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
							fixtures.VariationDefault: new(any(map[string]any{fixtures.FlagsetDefault: true})),
							fixtures.VariationTrue:    new(any(map[string]any{fixtures.TrueLiteral: true})),
							fixtures.VariationFalse:   new(any(map[string]any{fixtures.FalseLiteral: true})),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        map[string]any{fixtures.TrueLiteral: true},
				wantErr:     false,
				expectedLog: `user="random-key", flag="test-flag", value="map[true:true]", variation="True"`,
			},
			{
				name: getFalseValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(randomKeySsssOne),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.AnonymousEqTrue),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 90,
									fixtures.VariationTrue:  10,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(map[string]any{fixtures.FlagsetDefault: true})),
							fixtures.VariationTrue:    new(any(map[string]any{fixtures.TrueLiteral: true})),
							fixtures.VariationFalse:   new(any(map[string]any{fixtures.FalseLiteral: true})),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        map[string]any{fixtures.FalseLiteral: true},
				wantErr:     false,
				expectedLog: `user="random-key-ssss1", flag="test-flag", value="map[false:true]", variation="False"`,
			},
			{
				name: getDefaultValueWhen,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.QueryKeyEqKey),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 0,
									fixtures.VariationTrue:  100,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
							fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
							fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want:        map[string]any{defaultNotkey: true},
				wantErr:     true,
				expectedLog: `user="random-key-ssss1", flag="test-flag", value="map[default-notkey:true]", variation="SdkDefault"`,
			},
			{
				name: getSdkDefaultValue,
				args: args{
					offline:       true,
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  map[string]any{defaultNotkey: true},
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want:        map[string]any{defaultNotkey: true},
				wantErr:     false,
				expectedLog: "",
			},
		})
}

func TestClient_JSONVariationDetails(t *testing.T) {
	t.Parallel()

	type args struct {
		evaluationCtx ffcontext.Context
		cacheMock     flagSource
		defaultValue  map[string]any
		flagKey       string
		offline       bool
		disableInit   bool
	}

	tests := []struct {
		name        string
		expectedLog string
		want        model.VariationResult[map[string]any]
		args        args
		wantErr     bool
	}{
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  map[string]any{defaultNotkey: true},
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[map[string]any]{
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDisabled,
				Value:         map[string]any{defaultNotkey: true},
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="disable-flag", value="map[default-notkey:true]", variation="SdkDefault"`,
		},
		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  map[string]any{defaultNotkey: true},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(map[string]any{fixtures.FlagsetDefault: true})),
						fixtures.VariationTrue:    new(any(map[string]any{fixtures.TrueLiteral: true})),
						fixtures.VariationFalse:   new(any(map[string]any{fixtures.FalseLiteral: true})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[map[string]any]{
				TrackEvents:   true,
				VariationType: fixtures.VariationDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDefault,
				Value:         map[string]any{fixtures.FlagsetDefault: true},
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="map[default:true]", variation="Default"`,
		},
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  map[string]any{defaultNotkey: true},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(map[string]any{fixtures.FlagsetDefault: true})),
						fixtures.VariationTrue:    new(any(map[string]any{fixtures.TrueLiteral: true})),
						fixtures.VariationFalse:   new(any(map[string]any{fixtures.FalseLiteral: true})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[map[string]any]{
				TrackEvents:   true,
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatch,
				Value:         map[string]any{fixtures.TrueLiteral: true},
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="map[true:true]", variation="True"`,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  map[string]any{defaultNotkey: true},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(map[string]any{fixtures.FlagsetDefault: true})),
						fixtures.VariationTrue:    new(any(map[string]any{fixtures.TrueLiteral: true})),
						fixtures.VariationFalse:   new(any(map[string]any{fixtures.FalseLiteral: true})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[map[string]any]{
				TrackEvents:   true,
				VariationType: fixtures.VariationFalse,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatchSplit,
				Value:         map[string]any{fixtures.FalseLiteral: true},
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="map[false:true]", variation="False"`,
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  map[string]any{defaultNotkey: true},
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[map[string]any]{
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonOffline,
				Value:         map[string]any{defaultNotkey: true},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				client *semaphore.Client
				logs   *slogutil.ObservedLogs
			)

			if !tt.args.disableInit {
				client, logs = newVariationTestClient(t, tt.args.flagKey, tt.args.cacheMock, tt.args.offline)
			}

			got, err := client.JSONVariationDetails(tt.args.flagKey, tt.args.evaluationCtx, tt.args.defaultValue)

			if client != nil {
				client.Close()
				assertExpectedLog(t, logs, tt.expectedLog)
			}

			if tt.wantErr {
				assert.Error(t, err, "JSONVariation() error = %v, wantErr %v", err, tt.wantErr)

				return
			}

			assert.Equal(t, tt.want, got, "JSONVariation() got = %v, want %v", got, tt.want)
		})
	}
}

func TestClient_StringVariation(t *testing.T) {
	t.Parallel()

	type args = variationArgs[string]

	runVariationTests(t, "StringVariation", (*semaphore.Client).StringVariation, []variationCase[string, string]{
		{
			name: callVariationBeforeInit,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  "",
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VarTrue:  new(any(true)),
						fixtures.VarFalse: new(any(false)),
					},
					Rules: &[]flagdef.Rule{{
						Query:       new(fixtures.QueryKeyEqKey),
						Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
					},
					BucketingKey: nil,
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.VarFalse),
					},
				}, nil),
				disableInit: true,
			},
			want:    "",
			wantErr: true,
		},
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want:        defaultNotkey,
			wantErr:     false,
			expectedLog: `user="random-key", flag="disable-flag", value="default-notkey", variation="SdkDefault"`,
		},
		{
			name: getErrorWhenCache,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errImpossibleToReadThe),
			},
			want:        defaultNotkey,
			wantErr:     true,
			expectedLog: `user="random-key", flag="key-not-exist", value="default-notkey", variation="SdkDefault"`,
		},
		{
			name: getDefaultValueWith,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errFlagKeyNotExist,
				),
			},
			want:        defaultNotkey,
			wantErr:     true,
			expectedLog: `user="random-key", flag="key-not-exist", value="default-notkey", variation="SdkDefault"`,
		},

		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        fixtures.FlagsetDefault,
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="default", variation="Default"`,
		},
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        fixtures.TrueLiteral,
			wantErr:     false,
			expectedLog: logTestFlagBool,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        fixtures.FalseLiteral,
			wantErr:     false,
			expectedLog: userRandomKeySsss,
		},
		{
			name: getDefaultValueWhen,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(1)),
						fixtures.VariationFalse:   new(any(2)),
						fixtures.VariationTrue:    new(any(3)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        defaultNotkey,
			wantErr:     true,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="default-notkey", variation="SdkDefault"`,
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want:        defaultNotkey,
			wantErr:     false,
			expectedLog: "",
		},
		{
			name: "Semver prerelease comparison - numeric prerelease identifiers",
			args: args{
				flagKey: fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContextBuilder("user-key").
					AddCustom("version", "1.0.0-2345").
					Build(),
				defaultValue: fixtures.FlagsetDefault,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:            new("semver_rule"),
							Query:           new("version gt \"1.0.0-1234\""),
							VariationResult: new("prerelease"),
						},
					},
					Variations: &map[string]*any{
						"prerelease":            new(any("newer-prerelease")),
						fixtures.FlagsetDefault: new(any("default-value")),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.FlagsetDefault),
					},
				}, nil),
			},
			want:        "newer-prerelease",
			wantErr:     false,
			expectedLog: `user="user-key", flag="test-flag", value="newer-prerelease", variation="prerelease"`,
		},
	})
}

func TestClient_StringVariationDetails(t *testing.T) {
	t.Parallel()

	type args struct {
		evaluationCtx ffcontext.Context
		cacheMock     flagSource
		flagKey       string
		defaultValue  string
		offline       bool
		disableInit   bool
	}

	tests := []struct {
		name        string
		expectedLog string
		want        model.VariationResult[string]
		args        args
		wantErr     bool
	}{
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[string]{
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDisabled,
				Value:         defaultNotkey,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="disable-flag", value="default-notkey", variation="SdkDefault"`,
		},
		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[string]{
				TrackEvents:   true,
				VariationType: fixtures.VariationDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDefault,
				Value:         fixtures.FlagsetDefault,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="default", variation="Default"`,
		},
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[string]{
				TrackEvents:   true,
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatch,
				Value:         fixtures.TrueLiteral,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: logTestFlagBool,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  defaultNotkey,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.FlagsetDefault)),
						fixtures.VariationTrue:    new(any(fixtures.TrueLiteral)),
						fixtures.VariationFalse:   new(any(fixtures.FalseLiteral)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.VariationResult[string]{
				TrackEvents:   true,
				VariationType: fixtures.VariationFalse,
				Failed:        false,
				Reason:        flagdef.ReasonTargetingMatchSplit,
				Value:         fixtures.FalseLiteral,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: userRandomKeySsss,
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  defaultNotkey,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.VariationResult[string]{
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonOffline,
				Value:         defaultNotkey,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				client *semaphore.Client
				logs   *slogutil.ObservedLogs
			)

			if !tt.args.disableInit {
				client, logs = newVariationTestClient(t, tt.args.flagKey, tt.args.cacheMock, tt.args.offline)
			}

			got, err := client.StringVariationDetails(tt.args.flagKey, tt.args.evaluationCtx, tt.args.defaultValue)

			if client != nil {
				client.Close()
				assertExpectedLog(t, logs, tt.expectedLog)
			}

			if tt.wantErr {
				assert.Error(t, err, "StringVariation() error = %v, wantErr %v", err, tt.wantErr)

				return
			}

			assert.Equal(t, tt.want, got, "StringVariation() got = %v, want %v", got, tt.want)
		})
	}
}

func TestClient_IntVariation(t *testing.T) {
	t.Parallel()

	type args = variationArgs[int]

	runVariationTests(t, intVariation, (*semaphore.Client).IntVariation, []variationCase[int, int]{
		{
			name: callVariationBeforeInit,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  1,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VarTrue:  new(any(true)),
						fixtures.VarFalse: new(any(false)),
					},
					Rules: &[]flagdef.Rule{{
						Query:       new(fixtures.QueryKeyEqKey),
						Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
					},
					BucketingKey: nil,
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.VarFalse),
					},
				}, nil),
				disableInit: true,
			},
			want:    1,
			wantErr: true,
		},
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  125,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want:        125,
			wantErr:     false,
			expectedLog: `user="random-key", flag="disable-flag", value="125", variation="SdkDefault"`,
		},
		{
			name: getErrorWhenCache,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  118,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errImpossibleToReadThe),
			},
			want:        118,
			wantErr:     true,
			expectedLog: `user="random-key", flag="key-not-exist", value="118", variation="SdkDefault"`,
		},
		{
			name: getDefaultValueWith,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  118,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errFlagKeyNotExist,
				),
			},
			want:        118,
			wantErr:     true,
			expectedLog: `user="random-key", flag="key-not-exist", value="118", variation="SdkDefault"`,
		},
		{
			name: "Get default value rule not apply",
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  118,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(119)),
						fixtures.VariationTrue:    new(any(120)),
						fixtures.VariationFalse:   new(any(121)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        119,
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="119", variation="Default"`,
		},
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  118,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(119)),
						fixtures.VariationTrue:    new(any(120)),
						fixtures.VariationFalse:   new(any(121)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        120,
			wantErr:     false,
			expectedLog: logTestFlagInt,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  118,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(119)),
						fixtures.VariationTrue:    new(any(120)),
						fixtures.VariationFalse:   new(any(121)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        121,
			wantErr:     false,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="121", variation="False"`,
		},
		{
			name: getDefaultValueWhen,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(randomKeySsssOne),
				defaultValue:  118,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationFalse:   new(any(fixtures.PlaceholderXxx)),
						fixtures.VariationTrue:    new(any(fixtures.PlaceholderXxx)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        118,
			wantErr:     true,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="118", variation="SdkDefault"`,
		},
		{
			name: "Convert float to Int",
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  118,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(any(119.1)),
						fixtures.VariationTrue:    new(any(120.1)),
						fixtures.VariationFalse:   new(any(121.1)),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want:        120,
			wantErr:     false,
			expectedLog: logTestFlagInt,
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  125,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want:        125,
			wantErr:     false,
			expectedLog: "",
		},
	})
}

func TestClient_IntVariationDetails(t *testing.T) {
	t.Parallel()

	type args = variationArgs[int]

	runVariationTests(
		t,
		intVariation,
		(*semaphore.Client).IntVariationDetails,
		[]variationCase[int, model.VariationResult[int]]{
			{
				name: getDefaultValueIf,
				args: args{
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  125,
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want: model.VariationResult[int]{
					TrackEvents:   true,
					VariationType: flagdef.VariationSDKDefault,
					Failed:        false,
					Reason:        flagdef.ReasonDisabled,
					Value:         125,
					Cacheable:     true,
					Version:       "",
					ErrorCode:     "",
					ErrorDetails:  "",
					Metadata:      nil,
					SegmentStatus: 0,
				},
				wantErr:     false,
				expectedLog: `user="random-key", flag="disable-flag", value="125", variation="SdkDefault"`,
			},
			{
				name: "Get default value rule not apply",
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  118,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.QueryKeyEqKey),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 0,
									fixtures.VariationTrue:  100,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(119)),
							fixtures.VariationTrue:    new(any(120)),
							fixtures.VariationFalse:   new(any(121)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want: model.VariationResult[int]{
					TrackEvents:   true,
					VariationType: fixtures.VariationDefault,
					Failed:        false,
					Reason:        flagdef.ReasonDefault,
					Value:         119,
					Cacheable:     true,
					Version:       "",
					ErrorCode:     "",
					ErrorDetails:  "",
					Metadata:      nil,
					SegmentStatus: 0,
				},
				wantErr:     false,
				expectedLog: `user="random-key", flag="test-flag", value="119", variation="Default"`,
			},
			{
				name: getTrueValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
					defaultValue:  118,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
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
							fixtures.VariationDefault: new(any(119)),
							fixtures.VariationTrue:    new(any(120)),
							fixtures.VariationFalse:   new(any(121)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want: model.VariationResult[int]{
					TrackEvents:   true,
					VariationType: fixtures.VariationTrue,
					Failed:        false,
					Reason:        flagdef.ReasonTargetingMatch,
					Value:         120,
					Cacheable:     true,
					Metadata: map[string]any{
						fixtures.EvaluatedRuleName: fixtures.RuleOne,
					},
					Version:       "",
					ErrorCode:     "",
					ErrorDetails:  "",
					SegmentStatus: 0,
				},
				wantErr:     false,
				expectedLog: logTestFlagInt,
			},
			{
				name: getFalseValueRule,
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(randomKeySsssOne),
					defaultValue:  118,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
						Rules: &[]flagdef.Rule{
							{
								Name:  new(fixtures.RuleOne),
								Query: new(fixtures.AnonymousEqTrue),
								Percentages: &map[string]float64{
									fixtures.VariationFalse: 90,
									fixtures.VariationTrue:  10,
								},
							},
						},
						Variations: &map[string]*any{
							fixtures.VariationDefault: new(any(119)),
							fixtures.VariationTrue:    new(any(120)),
							fixtures.VariationFalse:   new(any(121)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want: model.VariationResult[int]{
					TrackEvents:   true,
					VariationType: fixtures.VariationFalse,
					Failed:        false,
					Reason:        flagdef.ReasonTargetingMatchSplit,
					Value:         121,
					Cacheable:     true,
					Metadata: map[string]any{
						fixtures.EvaluatedRuleName: fixtures.RuleOne,
					},
					Version:       "",
					ErrorCode:     "",
					ErrorDetails:  "",
					SegmentStatus: 0,
				},
				wantErr:     false,
				expectedLog: `user="random-key-ssss1", flag="test-flag", value="121", variation="False"`,
			},
			{
				name: "Convert float to Int",
				args: args{
					flagKey:       fixtures.FlagKeyTest,
					evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
					defaultValue:  118,
					cacheMock: newFlagSource(&flagdef.InternalFlag{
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
							fixtures.VariationDefault: new(any(119.1)),
							fixtures.VariationTrue:    new(any(120.1)),
							fixtures.VariationFalse:   new(any(121.1)),
						},
						DefaultRule: &flagdef.Rule{
							Name:            new(fixtures.RuleDefault),
							VariationResult: new(fixtures.VariationDefault),
						},
					}, nil),
				},
				want: model.VariationResult[int]{
					TrackEvents:   true,
					VariationType: fixtures.VariationTrue,
					Failed:        false,
					Reason:        flagdef.ReasonTargetingMatch,
					Value:         120,
					Cacheable:     true,
					Metadata: map[string]any{
						fixtures.EvaluatedRuleName: fixtures.RuleOne,
					},
					Version:       "",
					ErrorCode:     "",
					ErrorDetails:  "",
					SegmentStatus: 0,
				},
				wantErr:     false,
				expectedLog: logTestFlagInt,
			},
			{
				name: getSdkDefaultValue,
				args: args{
					offline:       true,
					flagKey:       disableFlag,
					evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
					defaultValue:  125,
					cacheMock:     newFlagSource(disabledFlag(), nil),
				},
				want: model.VariationResult[int]{
					TrackEvents:   false,
					VariationType: flagdef.VariationSDKDefault,
					Failed:        false,
					Reason:        flagdef.ReasonOffline,
					Value:         125,
					Version:       "",
					ErrorCode:     "",
					ErrorDetails:  "",
					Cacheable:     false,
					Metadata:      nil,
					SegmentStatus: 0,
				},
				wantErr:     false,
				expectedLog: "",
			},
		})
}

func rawVariationRows() []variationCase[any, model.RawVarResult] {
	type args = variationArgs[any]

	return []variationCase[any, model.RawVarResult]{
		{
			name: callVariationBeforeInit,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  "",
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VarTrue:  new(any(true)),
						fixtures.VarFalse: new(any(false)),
					},
					Rules: &[]flagdef.Rule{{
						Query:       new(fixtures.QueryKeyEqKey),
						Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0}},
					},
					BucketingKey: nil,
					DefaultRule: &flagdef.Rule{
						VariationResult: new(fixtures.VarFalse),
					},
				}, nil),
				disableInit: true,
			},
			wantErr: true,
			want: model.RawVarResult{
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeProviderNotReady,
				Value:         "",
				TrackEvents:   false,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
		},
		{
			name: getDefaultValueIf,
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.RawVarResult{
				Value:         true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				TrackEvents:   true,
				Reason:        flagdef.ReasonDisabled,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: logDisableFlagBool,
		},
		{
			name: getErrorWhenCache,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  "defaultValue",
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errImpossibleToReadThe),
			},
			want: model.RawVarResult{
				Value:         "defaultValue",
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				TrackEvents:   true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Cacheable:     false,
				Version:       "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: `user="random-key", flag="key-not-exist", value="defaultValue", variation="SdkDefault"`,
		},
		{
			name: getDefaultValueWith,
			args: args{
				flagKey:       keyNotExist,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  123456,
				cacheMock: newFlagSource(
					&flagdef.InternalFlag{},
					errFlagKeyNotExist,
				),
			},
			want: model.RawVarResult{
				Value:         123456,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				TrackEvents:   true,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Version:       "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     true,
			expectedLog: `user="random-key", flag="key-not-exist", value="123456", variation="SdkDefault"`,
		},
		{
			name: getDefaultValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  map[string]any{test123: fixtures.PlaceholderTest},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.QueryKeyEqKey),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 0,
								fixtures.VariationTrue:  100,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(
							any(map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest}),
						),
						fixtures.VariationTrue:  new(any(map[string]any{testTwo: fixtures.PlaceholderTest})),
						fixtures.VariationFalse: new(any(map[string]any{testThree: fixtures.PlaceholderTest})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.RawVarResult{
				Value:         map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest},
				VariationType: fixtures.VariationDefault,
				Failed:        false,
				TrackEvents:   true,
				Reason:        flagdef.ReasonDefault,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="map[test:test]", variation="Default"`,
		},
	}
}

func rawVariationRuleRows() []variationCase[any, model.RawVarResult] {
	type args = variationArgs[any]

	return []variationCase[any, model.RawVarResult]{
		{
			name: getTrueValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  map[string]any{test123: fixtures.PlaceholderTest},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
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
						fixtures.VariationDefault: new(
							any(map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest}),
						),
						fixtures.VariationTrue:  new(any(map[string]any{testTwo: fixtures.PlaceholderTest})),
						fixtures.VariationFalse: new(any(map[string]any{testThree: fixtures.PlaceholderTest})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.RawVarResult{
				Value:         map[string]any{testTwo: fixtures.PlaceholderTest},
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				TrackEvents:   true,
				Reason:        flagdef.ReasonTargetingMatch,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="test-flag", value="map[test2:test]", variation="True"`,
		},
		{
			name: getFalseValueRule,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(randomKeySsssOne),
				defaultValue:  map[string]any{test123: fixtures.PlaceholderTest},
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Rules: &[]flagdef.Rule{
						{
							Name:  new(fixtures.RuleOne),
							Query: new(fixtures.AnonymousEqTrue),
							Percentages: &map[string]float64{
								fixtures.VariationFalse: 90,
								fixtures.VariationTrue:  10,
							},
						},
					},
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(
							any(map[string]any{fixtures.PlaceholderTest: fixtures.PlaceholderTest}),
						),
						fixtures.VariationTrue:  new(any(map[string]any{testTwo: fixtures.PlaceholderTest})),
						fixtures.VariationFalse: new(any(map[string]any{testThree: fixtures.PlaceholderTest})),
					},
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
				}, nil),
			},
			want: model.RawVarResult{
				Value:         map[string]any{testThree: fixtures.PlaceholderTest},
				VariationType: fixtures.VariationFalse,
				Failed:        false,
				TrackEvents:   true,
				Reason:        flagdef.ReasonTargetingMatchSplit,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key-ssss1", flag="test-flag", value="map[test3:test]", variation="False"`,
		},
		{
			name: noExportedLog,
			args: args{
				flagKey:       fixtures.FlagKeyTest,
				evaluationCtx: anonymousContext(fixtures.UserKeyRandom),
				defaultValue:  true,
				cacheMock: newFlagSource(&flagdef.InternalFlag{
					Variations: &map[string]*any{
						fixtures.VariationDefault: new(any(false)),
						fixtures.VariationTrue:    new(any(true)),
						fixtures.VariationFalse:   new(any(false)),
					},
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
					DefaultRule: &flagdef.Rule{
						Name:            new(fixtures.RuleDefault),
						VariationResult: new(fixtures.VariationDefault),
					},
					TrackEvents: new(false),
				}, nil),
			},
			want: model.RawVarResult{
				Value:         true,
				VariationType: fixtures.VariationTrue,
				Failed:        false,
				TrackEvents:   false,
				Reason:        flagdef.ReasonTargetingMatch,
				Cacheable:     true,
				Metadata: map[string]any{
					fixtures.EvaluatedRuleName: fixtures.RuleOne,
				},
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: "",
		},
		{
			name: getSdkDefaultValue,
			args: args{
				offline:       true,
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  false,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.RawVarResult{
				Value:         false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				TrackEvents:   false,
				Reason:        flagdef.ReasonOffline,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Cacheable:     false,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: "",
		},
		{
			name: "should use interface default value if the flag is disabled",
			args: args{
				flagKey:       disableFlag,
				evaluationCtx: ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
				defaultValue:  nil,
				cacheMock:     newFlagSource(disabledFlag(), nil),
			},
			want: model.RawVarResult{
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Reason:        flagdef.ReasonDisabled,
				Value:         nil,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr:     false,
			expectedLog: `user="random-key", flag="disable-flag", value="<no value>", variation="SdkDefault"`,
		},
	}
}

func TestClient_RawVariation(t *testing.T) {
	t.Parallel()

	assertRaw := func(t *testing.T, want, got model.RawVarResult) {
		t.Helper()
		assert.Equal(t, want, got, "RawVariation() got = %v, want %v", got, want)
	}
	runVariationWithCheck(
		t,
		"RawVariation",
		(*semaphore.Client).RawVariation,
		assertRaw,
		slices.Concat(
			rawVariationRows(),
			rawVariationRuleRows(),
		),
	)
}

func TestNew_EnvironmentAndContextEnrichment(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "flags.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
flag1:
 variations:
   enabled: true
   disabled: false
 targeting:
   - query: env eq "staging"
     variation: enabled
 defaultRule:
   variation: disabled

`), 0o600))

	tests := []struct {
		enrichment  map[string]any
		name        string
		environment string
		want        bool
	}{
		{name: "the enrichment sets the environment", enrichment: map[string]any{envKey: staging}, want: true},
		{
			name:        "the environment and the enrichment agree",
			environment: staging,
			enrichment:  map[string]any{envKey: staging},
			want:        true,
		},
		{
			name:        "the explicit environment overrides the enrichment",
			environment: staging,
			enrichment:  map[string]any{envKey: "prod"},
			want:        true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			goff, err := semaphore.New(&semaphore.Config{
				PollingInterval:             500 * time.Millisecond,
				Retriever:                   &fileretriever.Retriever{Path: path},
				Environment:                 tt.environment,
				EvaluationContextEnrichment: tt.enrichment,
			})
			require.NoError(t, err)
			t.Cleanup(goff.Close)

			user := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyMy).Build()

			got, err := goff.BoolVariation(fixtures.FlagKeyOne, user, false)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			allFlags := goff.AllFlagsState(user)
			assert.Equal(t, tt.want, allFlags.GetFlags()[fixtures.FlagKeyOne].Value)
		})
	}
}

// anonymousContext builds an evaluation context that carries the anonymous attribute.
func anonymousContext(key string) ffcontext.EvaluationContext {
	return ffcontext.NewEvaluationContextBuilder(key).AddCustom("anonymous", true).Build()
}
