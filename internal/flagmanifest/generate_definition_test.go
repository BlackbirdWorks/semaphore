package flagmanifest_test

import (
	"embed"
	jsonv2 "encoding/json/v2"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/flagmanifest"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	emptyJSON                   = "empty.json"
	half                        = "Half"
	invalidConfigurationForFlag = "invalid configuration for flag bad-flag: impossible to find type"
	one                         = "One"
)

// variationsOf builds the map[string]*any value expected by InternalFlag.Variations
// from a plain map[string]any literal.
func variationsOf(values map[string]any) map[string]*any {
	out := make(map[string]*any, len(values))
	for k, v := range values {
		out[k] = &v
	}

	return out
}

func defaultRule(variation string) *flagdef.Rule {
	return &flagdef.Rule{
		Name:            new("defaultRule"),
		VariationResult: new(variation),
	}
}

// boolFlag returns a minimal boolean InternalFlag whose variations are True/False
// and whose default rule selects the variation passed in.
func boolFlag(defaultVariation string, metadata map[string]any) flagdef.InternalFlag {
	internalFlag := flagdef.InternalFlag{
		Variations:  new(variationsOf(map[string]any{fixtures.VariationTrue: true, fixtures.VariationFalse: false})),
		DefaultRule: defaultRule(defaultVariation),
	}
	if metadata != nil {
		internalFlag.Metadata = &metadata
	}

	return internalFlag
}

// boolFlagWithExperimentation is like boolFlag but attaches an experimentation window.
func boolFlagWithExperimentation(
	defaultVariation string,
	metadata map[string]any,
	experimentationStart, experimentationEnd time.Time,
) flagdef.InternalFlag {
	internalFlag := boolFlag(defaultVariation, metadata)
	s, e := experimentationStart, experimentationEnd
	internalFlag.Experimentation = &flagdef.ExperimentationRollout{
		Start: flagspec.UTCPtr(s),
		End:   flagspec.UTCPtr(e),
	}

	return internalFlag
}

//go:embed testdata/fixtures
var fixturesFS embed.FS

type generateDefinitionCase struct {
	flags   map[string]flagdef.InternalFlag
	name    string
	fixture string
	// wantErr, when non-empty, asserts the returned error contains it.
	// In that case the manifest output (and fixture) are not checked.
	wantErr string
	// wantLogs is the set of expected slog messages. Map iteration is
	// non-deterministic, so order is not asserted.
	wantLogs []string
}

func runGenerateDefinitionTests(t *testing.T, tests []generateDefinitionCase) {
	t.Helper()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)

			got, err := flagmanifest.GenerateDefinitionFromInternalFlags(logctx.With(t.Context(), logger), tt.flags)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			actual, mErr := jsonv2.Marshal(got, jsonkit.Indented("  "))
			require.NoError(t, mErr)
			fixture.Assert(t, fixturesFS, tt.fixture, actual)

			entries := logs.All()
			msgs := make([]string, len(entries))

			for idx, entry := range entries {
				assert.Equal(t, slog.LevelWarn, entry.Level)

				var msg strings.Builder
				msg.WriteString(entry.Message)

				for _, attr := range entry.Attrs {
					msg.WriteByte(' ')
					msg.WriteString(attr.Key)
					msg.WriteByte('=')
					msg.WriteString(attr.Value.String())
				}

				msgs[idx] = msg.String()
			}

			assert.ElementsMatch(t, tt.wantLogs, msgs)
		})
	}
}

func TestGenerateDefinition(t *testing.T) {
	t.Parallel()

	runGenerateDefinitionTests(t, []generateDefinitionCase{
		{
			name:    "empty input produces empty manifest",
			flags:   map[string]flagdef.InternalFlag{},
			fixture: emptyJSON,
		},
		{
			name: "boolean flag",
			flags: map[string]flagdef.InternalFlag{
				"boolean-flag": boolFlag(fixtures.VariationFalse, map[string]any{
					fixtures.DefaultValue:     false,
					fixtures.DescriptionField: "a boolean flag",
				}),
			},
			fixture: "boolean.json",
		},
		{
			name: "boolean flag with experimentation",
			flags: map[string]flagdef.InternalFlag{
				"exp-flag": boolFlagWithExperimentation(
					fixtures.VariationFalse,
					map[string]any{
						fixtures.DefaultValue:     false,
						fixtures.DescriptionField: "A/B experiment",
					},
					time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
					time.Date(2026, 6, 30, 23, 59, 59, 0, time.UTC),
				),
			},
			fixture: "experimentation.json",
		},
		{
			name: "string flag",
			flags: map[string]flagdef.InternalFlag{
				"string-flag": {
					Variations:  new(variationsOf(map[string]any{"A": "a", "B": "b"})),
					DefaultRule: defaultRule("A"),
					Metadata: new(map[string]any{
						fixtures.DefaultValue:     "a",
						fixtures.DescriptionField: "strings",
					}),
				},
			},
			fixture: "string.json",
		},
		{
			name: "integer flag",
			flags: map[string]flagdef.InternalFlag{
				"int-flag": {
					Variations:  new(variationsOf(map[string]any{one: 1, "Two": 2})),
					DefaultRule: defaultRule(one),
					Metadata: new(map[string]any{
						fixtures.DefaultValue:     1,
						fixtures.DescriptionField: "ints",
					}),
				},
			},
			fixture: "integer.json",
		},
		{
			name: "float flag without description",
			flags: map[string]flagdef.InternalFlag{
				"float-flag": {
					Variations:  new(variationsOf(map[string]any{half: 0.5, "OneAndHalf": 1.5})),
					DefaultRule: defaultRule(half),
					Metadata: new(map[string]any{
						fixtures.DefaultValue: 0.5,
					}),
				},
			},
			fixture: "float.json",
		},
		{
			name: "object flag",
			flags: map[string]flagdef.InternalFlag{
				"object-flag": {
					Variations: new(variationsOf(map[string]any{
						"A": map[string]any{fixtures.MetadataKey: "value-a"},
						"B": map[string]any{fixtures.MetadataKey: "value-b"},
					})),
					DefaultRule: defaultRule("A"),
					Metadata: new(map[string]any{
						fixtures.DefaultValue:     map[string]any{fixtures.MetadataKey: "value-a"},
						fixtures.DescriptionField: "objects",
					}),
				},
			},
			fixture: "object.json",
		},
		{
			name: "int and float .0 mix resolves to integer",
			flags: map[string]flagdef.InternalFlag{
				"mixed-flag": {
					Variations:  new(variationsOf(map[string]any{"Whole": 1, half: 2.0})),
					DefaultRule: defaultRule("Whole"),
					Metadata: new(map[string]any{
						fixtures.DefaultValue:     1,
						fixtures.DescriptionField: "int as float",
					}),
				},
			},
			fixture: "int_as_float.json",
		},
		{
			name: "int and non-whole float mix resolves to float",
			flags: map[string]flagdef.InternalFlag{
				"mixed-flag": {
					Variations:  new(variationsOf(map[string]any{one: 1, "OneAndHalf": 1.5})),
					DefaultRule: defaultRule(one),
					Metadata: new(map[string]any{
						fixtures.DefaultValue:     1,
						fixtures.DescriptionField: "float and int",
					}),
				},
			},
			fixture: "float_and_int.json",
		},
		{
			name: "missing description metadata defaults to empty string",
			flags: map[string]flagdef.InternalFlag{
				"minimal-flag": boolFlag(fixtures.VariationFalse, map[string]any{
					fixtures.DefaultValue: false,
				}),
			},
			fixture: "no_description.json",
		},
		{
			name: "non-string description is ignored",
			flags: map[string]flagdef.InternalFlag{
				"weird-flag": boolFlag(fixtures.VariationFalse, map[string]any{
					fixtures.DefaultValue:     false,
					fixtures.DescriptionField: 42,
				}),
			},
			fixture: "description_non_string.json",
		},
	})
}

func TestGenerateDefinition_SkipsAndErrors(t *testing.T) {
	t.Parallel()

	runGenerateDefinitionTests(t, []generateDefinitionCase{
		{
			name: "flag without metadata is skipped and logged",
			flags: map[string]flagdef.InternalFlag{
				"no-meta": {
					Variations: new(variationsOf(
						map[string]any{fixtures.VariationTrue: true, fixtures.VariationFalse: false},
					)),
					DefaultRule: defaultRule(fixtures.VariationFalse),
				},
			},
			fixture:  emptyJSON,
			wantLogs: []string{"flag ignored: no default value provided flag=no-meta"},
		},
		{
			name: "metadata without defaultValue is skipped and logged",
			flags: map[string]flagdef.InternalFlag{
				"no-default": boolFlag(fixtures.VariationFalse, map[string]any{
					fixtures.DescriptionField: "no default",
				}),
			},
			fixture:  emptyJSON,
			wantLogs: []string{"flag ignored: no default value provided flag=no-default"},
		},
		{
			name: "valid flag is kept while invalid sibling is skipped",
			flags: map[string]flagdef.InternalFlag{
				"valid-flag": boolFlag(fixtures.VariationTrue, map[string]any{
					fixtures.DefaultValue: true,
				}),
				"skipped-flag": boolFlag(fixtures.VariationTrue, map[string]any{
					fixtures.DescriptionField: "no default",
				}),
			},
			fixture:  "partial_skip.json",
			wantLogs: []string{"flag ignored: no default value provided flag=skipped-flag"},
		},
		{
			name: "multiple valid flags are all serialized",
			flags: map[string]flagdef.InternalFlag{
				"flag-a": boolFlag(fixtures.VariationTrue, map[string]any{
					fixtures.DefaultValue: true,
				}),
				"flag-b": {
					Variations:  new(variationsOf(map[string]any{one: 1, "Two": 2})),
					DefaultRule: defaultRule(one),
					Metadata: new(map[string]any{
						fixtures.DefaultValue:     1,
						fixtures.DescriptionField: "second",
					}),
				},
			},
			fixture: "multi_flags.json",
		},
		{
			name: "unsupported variation type returns wrapped error",
			flags: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyBad: {
					Variations: new(variationsOf(map[string]any{
						"Slice": []int{1, 2, 3},
					})),
					DefaultRule: defaultRule("Slice"),
					Metadata: new(map[string]any{
						fixtures.DefaultValue: []int{1, 2, 3},
					}),
				},
			},
			wantErr: invalidConfigurationForFlag,
		},
		{
			name: "incompatible variation types return wrapped error",
			flags: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyBad: {
					Variations:  new(variationsOf(map[string]any{"A": true, "B": "string"})),
					DefaultRule: defaultRule("A"),
					Metadata: new(map[string]any{
						fixtures.DefaultValue: true,
					}),
				},
			},
			wantErr: invalidConfigurationForFlag,
		},
		{
			name: "empty variations map returns wrapped error",
			flags: map[string]flagdef.InternalFlag{
				fixtures.FlagKeyBad: {
					Variations:  new(variationsOf(map[string]any{})),
					DefaultRule: defaultRule(""),
					Metadata: new(map[string]any{
						fixtures.DefaultValue: "ignored",
					}),
				},
			},
			wantErr: invalidConfigurationForFlag,
		},
	})
}
