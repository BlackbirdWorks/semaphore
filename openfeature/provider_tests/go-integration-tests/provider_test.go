package integrationtests_test

import (
	"context"
	"fmt"
	"maps"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	gofeatureflag "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag/pkg"
	of "github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	pullRequestLinkKey              = "pr_link"
	metadataDescriptionText         = "this is a test"
	flagBoolTargetingMatch          = "bool_targeting_match"
	variationTrue                   = "True"
	descriptionKey                  = "description"
	cacheableMetadataKey            = "gofeatureflag_cacheable"
	issueLinkPull916                = "https://github.com/thomaspoignant/go-feature-flag/pull/916"
	variationSdkDefault             = "SdkDefault"
	flagStringKey                   = "string_key"
	testNameFlagNotExists           = "should error if flag does not exists"
	flagNotExists                   = "does_not_exists"
	errFlagNotExists                = "flag for key 'does_not_exists' does not exist"
	relayProxyURL                   = "http://localhost:1031/"
	relayProxyAPIKey                = testsecret.Decode("YXV0aG9yaXplZF90b2tlbg==")
	flagsetDefault                  = "default"
	testNameStringTypeMismatch      = "should error if we expect a string and got another type"
	flagBooleanSemverTargetingMatch = "boolean_semver_targeting_match"
)

// newRemoteClient is a client of its own, named by the test, on a provider that evaluates on the relay proxy at the
// endpoint with the API key.
func newRemoteClient(t *testing.T, endpoint, apiKey string) *of.Client {
	t.Helper()

	provider, err := gofeatureflag.NewProvider(gofeatureflag.ProviderOptions{
		Endpoint:       endpoint,
		APIKey:         apiKey,
		EvaluationType: gofeatureflag.EvaluationTypeRemote,
	})
	require.NoError(t, err)
	require.NoError(t, of.SetNamedProviderAndWait(t.Name(), provider))

	return of.NewClient(t.Name())
}

// assertEvaluationError checks the error of an evaluation: none when the case wants no error code, else the one that
// the provider builds from the code and the message.
func assertEvaluationError(t *testing.T, err error, code of.ErrorCode, message string) {
	t.Helper()

	if code == "" {
		require.NoError(t, err)

		return
	}

	require.Error(t, err)
	assert.Equal(t, fmt.Sprintf("error code: %s: %s", code, message), err.Error())
}

func defaultEvaluationCtx() of.EvaluationContext {
	return of.NewEvaluationContext(
		"d45e303a-38c2-11ed-a261-0242ac120002",
		map[string]any{
			"email":        "john.doe@gofeatureflag.org",
			"firstname":    "john",
			"lastname":     "doe",
			"anonymous":    false,
			"professional": true,
			"rate":         3.14,
			"age":          30,
			"admin":        true,
			"version":      "10.0.0-10",
			"company_info": map[string]any{
				"name": "my_company",
				"size": 120,
			},
			"labels": []string{
				"pro", "beta",
			},
		},
	)
}

func withOverrides(base of.EvaluationContext, overrides map[string]any) of.EvaluationContext {
	newAttributes := make(map[string]any, len(base.Attributes()))
	maps.Copy(newAttributes, base.Attributes())
	maps.Copy(newAttributes, overrides)

	return of.NewEvaluationContext("d45e303a-38c2-11ed-a261-0242ac120002", newAttributes)
}

func TestProvider_module_BooleanEvaluation(t *testing.T) {
	t.Parallel()

	type args struct {
		evalCtx      of.EvaluationContext
		flag         string
		defaultValue bool
	}

	tests := []struct {
		want of.BooleanEvaluationDetails
		name string
		args args
	}{
		{
			name: "should resolve a valid boolean flag with TARGETING_MATCH reason",
			args: args{
				flag:         flagBoolTargetingMatch,
				defaultValue: false,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.BooleanEvaluationDetails{
				Value: true,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagBoolTargetingMatch,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationTrue,
						Reason:       of.TargetingMatchReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       metadataDescriptionText,
							cacheableMetadataKey: true,
							pullRequestLinkKey:   issueLinkPull916,
						},
					},
				},
			},
		},
		{
			name: "should use boolean default value if the flag is disabled",
			args: args{
				flag:         "disabled_bool",
				defaultValue: false,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.BooleanEvaluationDetails{
				Value: false,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  "disabled_bool",
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationSdkDefault,
						Reason:       of.DisabledReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       metadataDescriptionText,
							cacheableMetadataKey: true,
							pullRequestLinkKey:   issueLinkPull916,
						},
					},
				},
			},
		},
		{
			name: "should error if we expect a boolean and got another type",
			args: args{
				flag:         flagStringKey,
				defaultValue: false,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.BooleanEvaluationDetails{
				Value: false,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagStringKey,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "",
						Reason:       of.ErrorReason,
						ErrorCode:    of.TypeMismatchCode,
						ErrorMessage: "resolved value CC0000 is not of boolean type",
						FlagMetadata: map[string]any{},
					},
				},
			},
		},
		{
			name: testNameFlagNotExists,
			args: args{
				flag:         flagNotExists,
				defaultValue: false,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.BooleanEvaluationDetails{
				Value: false,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagNotExists,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "",
						Reason:       of.ErrorReason,
						ErrorCode:    of.FlagNotFoundCode,
						ErrorMessage: errFlagNotExists,
						FlagMetadata: map[string]any{},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRemoteClient(t, relayProxyURL, relayProxyAPIKey)
			value, err := client.BooleanValueDetails(
				context.TODO(),
				tt.args.flag,
				tt.args.defaultValue,
				tt.args.evalCtx,
			)

			assertEvaluationError(t, err, tt.want.ErrorCode, tt.want.ErrorMessage)

			assert.Equal(t, tt.want, value)
		})
	}
}

func TestProvider_module_StringEvaluation(t *testing.T) {
	t.Parallel()

	type args struct {
		evalCtx      of.EvaluationContext
		flag         string
		defaultValue string
	}

	tests := []struct {
		want of.StringEvaluationDetails
		args args
		name string
	}{
		{
			name: "should resolve a valid string flag with TARGETING_MATCH reason",
			args: args{
				flag:         flagStringKey,
				defaultValue: flagsetDefault,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.StringEvaluationDetails{
				Value: "CC0000",
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagStringKey,
					FlagType: of.String,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationTrue,
						Reason:       of.TargetingMatchReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       metadataDescriptionText,
							cacheableMetadataKey: true,
							pullRequestLinkKey:   issueLinkPull916,
						},
					},
				},
			},
		},
		{
			name: "should use string default value if the flag is disabled",
			args: args{
				flag:         "disabled_string",
				defaultValue: flagsetDefault,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.StringEvaluationDetails{
				Value: flagsetDefault,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  "disabled_string",
					FlagType: of.String,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationSdkDefault,
						Reason:       of.DisabledReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       metadataDescriptionText,
							cacheableMetadataKey: true,
							pullRequestLinkKey:   issueLinkPull916,
						},
					},
				},
			},
		},
		{
			name: testNameStringTypeMismatch,
			args: args{
				flag:         flagBoolTargetingMatch,
				defaultValue: flagsetDefault,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.StringEvaluationDetails{
				Value: flagsetDefault,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagBoolTargetingMatch,
					FlagType: of.String,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "",
						Reason:       of.ErrorReason,
						ErrorCode:    of.TypeMismatchCode,
						ErrorMessage: "resolved value true is not of string type",
						FlagMetadata: map[string]any{},
					},
				},
			},
		},
		{
			name: testNameFlagNotExists,
			args: args{
				flag:         flagNotExists,
				defaultValue: flagsetDefault,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.StringEvaluationDetails{
				Value: flagsetDefault,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagNotExists,
					FlagType: of.String,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "",
						Reason:       of.ErrorReason,
						ErrorCode:    of.FlagNotFoundCode,
						ErrorMessage: errFlagNotExists,
						FlagMetadata: map[string]any{},
					},
				},
			},
		},
		{
			name: "should resolve a targeting match if rule contains filed from evaluationContextEnrichment",
			args: args{
				flag:         "flag-use-evaluation-context-enrichment",
				defaultValue: flagsetDefault,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.StringEvaluationDetails{
				Value: "A",
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  "flag-use-evaluation-context-enrichment",
					FlagType: of.String,
					ResolutionDetail: of.ResolutionDetail{
						Variant: "A",
						Reason:  of.TargetingMatchReason,
						FlagMetadata: map[string]any{
							cacheableMetadataKey: true,
						},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRemoteClient(t, relayProxyURL, relayProxyAPIKey)
			value, err := client.StringValueDetails(context.TODO(), tt.args.flag, tt.args.defaultValue, tt.args.evalCtx)

			assertEvaluationError(t, err, tt.want.ErrorCode, tt.want.ErrorMessage)

			assert.Equal(t, tt.want, value)
		})
	}
}

// numberKind is what differs between the float and the integer evaluation: the flags, the values and the words of the
// type mismatch.
type numberKind[T float64 | int64] struct {
	defaultValue T
	flagValue    T
	flag         string
	disabledFlag string
	typeWord     string
	// nameWord is the word that the names of the cases use (the integer cases are named after the float ones).
	nameWord string
	flagType of.Type
}

// numberCase is one case of the evaluation of a number: the flag, the default, and what the provider returns.
type numberCase[T float64 | int64] struct {
	wantValue    T
	defaultValue T
	want         of.EvaluationDetails
	name         string
	flag         string
}

// numberCases are the four cases that the float and the integer evaluation share: a flag that matches its targeting, a
// disabled flag, a flag of another type, and a flag that does not exist.
func numberCases[T float64 | int64](kind numberKind[T]) []numberCase[T] {
	metadata := func() map[string]any {
		return map[string]any{
			descriptionKey:       metadataDescriptionText,
			cacheableMetadataKey: true,
			pullRequestLinkKey:   issueLinkPull916,
		}
	}
	details := func(flag string, resolution of.ResolutionDetail) of.EvaluationDetails {
		return of.EvaluationDetails{FlagKey: flag, FlagType: kind.flagType, ResolutionDetail: resolution}
	}

	return []numberCase[T]{
		{
			name: "should resolve a valid " + kind.nameWord + " flag with TARGETING_MATCH reason",
			flag: kind.flag, defaultValue: kind.defaultValue, wantValue: kind.flagValue,
			want: details(kind.flag, of.ResolutionDetail{
				Variant: variationTrue, Reason: of.TargetingMatchReason, FlagMetadata: metadata(),
			}),
		},
		{
			name: "should use " + kind.nameWord + " default value if the flag is disabled",
			flag: kind.disabledFlag, defaultValue: kind.defaultValue, wantValue: kind.defaultValue,
			want: details(kind.disabledFlag, of.ResolutionDetail{
				Variant: variationSdkDefault, Reason: of.DisabledReason, FlagMetadata: metadata(),
			}),
		},
		{
			name: testNameStringTypeMismatch,
			flag: flagBoolTargetingMatch, defaultValue: kind.defaultValue, wantValue: kind.defaultValue,
			want: details(flagBoolTargetingMatch, of.ResolutionDetail{
				Reason:       of.ErrorReason,
				ErrorCode:    of.TypeMismatchCode,
				ErrorMessage: "resolved value true is not of " + kind.typeWord + " type",
				FlagMetadata: map[string]any{},
			}),
		},
		{
			name: testNameFlagNotExists,
			flag: flagNotExists, defaultValue: kind.defaultValue, wantValue: kind.defaultValue,
			want: details(flagNotExists, of.ResolutionDetail{
				Reason:       of.ErrorReason,
				ErrorCode:    of.FlagNotFoundCode,
				ErrorMessage: errFlagNotExists,
				FlagMetadata: map[string]any{},
			}),
		},
	}
}

func TestProvider_module_FloatEvaluation(t *testing.T) {
	t.Parallel()

	kind := numberKind[float64]{
		flag: "double_key", disabledFlag: "disabled_float", typeWord: ofrepFloat, nameWord: ofrepFloat,
		flagType:     of.Float,
		defaultValue: 123.45, flagValue: 100.25,
	}

	for _, tt := range numberCases(kind) {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRemoteClient(t, relayProxyURL, relayProxyAPIKey)
			value, err := client.FloatValueDetails(context.TODO(), tt.flag, tt.defaultValue, defaultEvaluationCtx())

			assertEvaluationError(t, err, tt.want.ErrorCode, tt.want.ErrorMessage)

			assert.Equal(t, of.FloatEvaluationDetails{Value: tt.wantValue, EvaluationDetails: tt.want}, value)
		})
	}
}

func TestProvider_module_IntEvaluation(t *testing.T) {
	t.Parallel()

	kind := numberKind[int64]{
		flag: "integer_key", disabledFlag: "disabled_int", typeWord: "integer", nameWord: ofrepFloat, flagType: of.Int,
		defaultValue: 123, flagValue: 100,
	}

	for _, tt := range numberCases(kind) {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRemoteClient(t, relayProxyURL, relayProxyAPIKey)
			value, err := client.IntValueDetails(context.TODO(), tt.flag, tt.defaultValue, defaultEvaluationCtx())

			assertEvaluationError(t, err, tt.want.ErrorCode, tt.want.ErrorMessage)

			assert.Equal(t, of.IntEvaluationDetails{Value: tt.wantValue, EvaluationDetails: tt.want}, value)
		})
	}
}

func TestProvider_module_ObjectEvaluation(t *testing.T) {
	t.Parallel()

	type args struct {
		evalCtx      of.EvaluationContext
		defaultValue any
		flag         string
	}

	tests := []struct {
		want of.InterfaceEvaluationDetails
		args args
		name string
	}{
		{
			name: "should resolve a valid interface flag with TARGETING_MATCH reason",
			args: args{
				flag:         "object_key",
				defaultValue: nil,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.InterfaceEvaluationDetails{
				Value: map[string]any{
					"test":  "test1",
					"test2": false,
					"test3": 123.3,
					"test4": float64(1),
				},
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  "object_key",
					FlagType: of.Object,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationTrue,
						Reason:       of.TargetingMatchReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       metadataDescriptionText,
							cacheableMetadataKey: true,
							pullRequestLinkKey:   issueLinkPull916,
						},
					},
				},
			},
		},
		{
			name: "should use interface default value if the flag is disabled",
			args: args{
				flag:         "disabled_interface",
				defaultValue: nil,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.InterfaceEvaluationDetails{
				Value: nil,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  "disabled_interface",
					FlagType: of.Object,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationSdkDefault,
						Reason:       of.DisabledReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       metadataDescriptionText,
							cacheableMetadataKey: true,
							pullRequestLinkKey:   issueLinkPull916,
						},
					},
				},
			},
		},
		{
			name: testNameFlagNotExists,
			args: args{
				flag:         flagNotExists,
				defaultValue: nil,
				evalCtx:      defaultEvaluationCtx(),
			},
			want: of.InterfaceEvaluationDetails{
				Value: nil,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagNotExists,
					FlagType: of.Object,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "",
						Reason:       of.ErrorReason,
						ErrorCode:    of.FlagNotFoundCode,
						ErrorMessage: errFlagNotExists,
						FlagMetadata: map[string]any{},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRemoteClient(t, relayProxyURL, relayProxyAPIKey)
			value, err := client.ObjectValueDetails(context.TODO(), tt.args.flag, tt.args.defaultValue, tt.args.evalCtx)

			assertEvaluationError(t, err, tt.want.ErrorCode, tt.want.ErrorMessage)

			assert.Equal(t, tt.want, value)
		})
	}
}

func TestProvider_apikey_relay_proxy(t *testing.T) {
	t.Parallel()

	type args struct {
		apiKey string
	}

	tests := []struct {
		want of.BooleanEvaluationDetails
		name string
		args args
	}{
		{
			name: "should resolve a valid flag with an apiKey",
			args: args{
				apiKey: testsecret.Decode("YXV0aG9yaXplZF90b2tlbg=="),
			},
			want: of.BooleanEvaluationDetails{
				Value: true,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagBoolTargetingMatch,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationTrue,
						Reason:       of.TargetingMatchReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       metadataDescriptionText,
							cacheableMetadataKey: true,
							pullRequestLinkKey:   issueLinkPull916,
						},
					},
				},
			},
		},
		{
			name: "should resolve a default value with an invalid apiKey",
			args: args{
				apiKey: testsecret.Decode("aW52YWxpZF90b2tlbg=="),
			},
			want: of.BooleanEvaluationDetails{
				Value: false,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagBoolTargetingMatch,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "",
						Reason:       of.ErrorReason,
						ErrorCode:    of.GeneralCode,
						ErrorMessage: "authentication/authorization error",
						FlagMetadata: map[string]any{},
					},
				},
			},
		},
		{
			name: "should resolve a default value with no apiKey",
			args: args{},
			want: of.BooleanEvaluationDetails{
				Value: false,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagBoolTargetingMatch,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "",
						Reason:       of.ErrorReason,
						ErrorCode:    of.GeneralCode,
						ErrorMessage: "authentication/authorization error",
						FlagMetadata: map[string]any{},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRemoteClient(t, "http://localhost:1032/", tt.args.apiKey)
			value, err := client.BooleanValueDetails(
				context.TODO(),
				flagBoolTargetingMatch,
				false,
				defaultEvaluationCtx(),
			)

			assertEvaluationError(t, err, tt.want.ErrorCode, tt.want.ErrorMessage)

			assert.Equal(t, tt.want, value)
		})
	}
}

func TestProvider_rules_semverEvaluation(t *testing.T) {
	t.Parallel()

	type args struct {
		evalCtx      of.EvaluationContext
		flag         string
		defaultValue bool
	}

	tests := []struct {
		want of.BooleanEvaluationDetails
		name string
		args args
	}{
		{
			name: "should resolve with TARGETING_MATCH reason for valid semver match",
			args: args{
				flag:    flagBooleanSemverTargetingMatch,
				evalCtx: defaultEvaluationCtx(),
			},
			want: of.BooleanEvaluationDetails{
				Value: true,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagBooleanSemverTargetingMatch,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      variationTrue,
						Reason:       of.TargetingMatchReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       "this is a semver matching test",
							cacheableMetadataKey: true,
							pullRequestLinkKey:   "https://github.com/thomaspoignant/go-feature-flag/pull/4764",
						},
					},
				},
			},
		},
		{
			name: "should resolve flag with STATIC reason for invalid semver match",
			args: args{
				flag: flagBooleanSemverTargetingMatch,
				evalCtx: withOverrides(defaultEvaluationCtx(), map[string]any{
					"version": "10.0.0-2",
				}),
			},
			want: of.BooleanEvaluationDetails{
				Value: false,
				EvaluationDetails: of.EvaluationDetails{
					FlagKey:  flagBooleanSemverTargetingMatch,
					FlagType: of.Boolean,
					ResolutionDetail: of.ResolutionDetail{
						Variant:      "False",
						Reason:       of.StaticReason,
						ErrorCode:    "",
						ErrorMessage: "",
						FlagMetadata: map[string]any{
							descriptionKey:       "this is a semver matching test",
							cacheableMetadataKey: true,
							pullRequestLinkKey:   "https://github.com/thomaspoignant/go-feature-flag/pull/4764",
						},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newRemoteClient(t, relayProxyURL, relayProxyAPIKey)
			value, err := client.BooleanValueDetails(
				context.TODO(),
				tt.args.flag,
				tt.args.defaultValue,
				tt.args.evalCtx,
			)

			assertEvaluationError(t, err, tt.want.ErrorCode, tt.want.ErrorMessage)

			assert.Equal(t, tt.want, value)
		})
	}
}
