package flagspec_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/utctime"
)

func validDocument() *flagspec.Document {
	m := fixtureDocument()
	m.APIVersion, m.Kind = flagspec.APIVersion, flagspec.DocumentKindManifest

	return m
}

func validFlagSet() *flagspec.FlagSetFile {
	d := fixtureFlagSet()
	d.APIVersion, d.Kind = flagspec.APIVersion, flagspec.DocumentKindFlagSet

	return d
}

// problem is the machine-readable part of a FieldError, as a test expects it.
type problem struct {
	code  flagspec.Code
	kind  flagspec.EntryKind
	name  string
	path  string
	index int
}

// problemsOf lists the problems of a validation error.
func problemsOf(t *testing.T, err error) []problem {
	t.Helper()

	if err == nil {
		return nil
	}

	var verr *flagspec.ValidationError

	require.ErrorAs(t, err, &verr)

	out := make([]problem, 0, len(verr.Problems))
	for _, p := range verr.Problems {
		out = append(out, problem{code: p.Code, kind: p.Kind, name: p.Name, path: p.Path, index: p.Index})
	}

	return out
}

func obj(code flagspec.Code, name string, index int, path string) problem {
	return problem{code: code, kind: flagspec.EntryObject, name: name, index: index, path: path}
}

func set(code flagspec.Code, name string, index int, path string) problem {
	return problem{code: code, kind: flagspec.EntryFlagSet, name: name, index: index, path: path}
}

func flagProblem(code flagspec.Code, name, path string) problem {
	return problem{code: code, kind: flagspec.EntryFlag, name: name, index: flagspec.NoIndex, path: path}
}

func docProblem(code flagspec.Code, path string) problem {
	return problem{code: code, kind: flagspec.EntryDocument, name: "", index: flagspec.NoIndex, path: path}
}

func TestValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate func(*flagspec.Document)
		name   string
		opts   []flagspec.ValidateOption
		want   []problem
	}{
		{name: "valid document", mutate: func(*flagspec.Document) {}},
		{name: "empty objects is valid", mutate: func(m *flagspec.Document) { m.Objects = nil }},
		{
			name:   "size zero is valid: the reader marks the entry",
			mutate: func(m *flagspec.Document) { m.Objects[0].Size = 0 },
		},
		{
			name:   "no channel",
			mutate: func(m *flagspec.Document) { m.Channel = "" },
			want:   []problem{docProblem(flagspec.CodeMissingValue, "channel")},
		},
		{
			name:   "generation zero",
			mutate: func(m *flagspec.Document) { m.Generation = 0 },
			want:   []problem{docProblem(flagspec.CodeInvalidValue, "generation")},
		},
		{
			name:   "the later object keeps the problem of a duplicate name",
			mutate: func(m *flagspec.Document) { m.Objects[1].Name = m.Objects[0].Name },
			want:   []problem{obj(flagspec.CodeDuplicateName, nameCheckoutFlags, 1, "objects[1].name")},
		},
		{
			name:   "bad name",
			mutate: func(m *flagspec.Document) { m.Objects[0].Name = "Bad_Name" },
			want:   []problem{obj(flagspec.CodeInvalidName, "Bad_Name", 0, pathObject0Name)},
		},
		{
			name:   "long name",
			mutate: func(m *flagspec.Document) { m.Objects[0].Name = "a" + strings.Repeat("b", 63) },
			want:   []problem{obj(flagspec.CodeInvalidName, "a"+strings.Repeat("b", 63), 0, pathObject0Name)},
		},
		{
			name:   "digit first",
			mutate: func(m *flagspec.Document) { m.Objects[0].Name = "1a" },
			want:   []problem{obj(flagspec.CodeInvalidName, "1a", 0, pathObject0Name)},
		},
		{
			name:   "max length name",
			mutate: func(m *flagspec.Document) { m.Objects[0].Name = "a" + strings.Repeat("9", 62) },
		},
		{
			name:   "bad kind",
			mutate: func(m *flagspec.Document) { m.Objects[0].Kind = "x" },
			want:   []problem{obj(flagspec.CodeInvalidValue, nameCheckoutFlags, 0, "objects[0].kind")},
		},
		{name: "toml flags", mutate: func(m *flagspec.Document) { m.Objects[0].Format = flagspec.FormatTOML }},
		{
			name:   "toml flag sets",
			mutate: func(m *flagspec.Document) { m.Objects[1].Format = flagspec.FormatTOML },
			want:   []problem{obj(flagspec.CodeInvalidValue, nameFlagSets, 1, "objects[1].format")},
		},
		{
			name:   "no connection",
			mutate: func(m *flagspec.Document) { m.Objects[0].Connection = "" },
			want:   []problem{obj(flagspec.CodeMissingValue, nameCheckoutFlags, 0, "objects[0].connection")},
		},
		{
			name:   "no key",
			mutate: func(m *flagspec.Document) { m.Objects[0].Key = "" },
			want:   []problem{obj(flagspec.CodeMissingValue, nameCheckoutFlags, 0, "objects[0].key")},
		},
		{
			name:   "newer object version is an entry problem",
			mutate: func(m *flagspec.Document) { m.Objects[1].Version = 2 },
			want:   []problem{obj(flagspec.CodeUnsupportedVersion, nameFlagSets, 1, "objects[1].version")},
		},
		{
			name:   "negative size",
			mutate: func(m *flagspec.Document) { m.Objects[0].Size = -1 },
			want:   []problem{obj(flagspec.CodeInvalidValue, nameCheckoutFlags, 0, "objects[0].size")},
		},
		{
			name:   "md5",
			mutate: func(m *flagspec.Document) { m.Objects[0].Checksum.Algorithm = algoMD5 },
			want:   []problem{obj(flagspec.CodeInvalidChecksum, nameCheckoutFlags, 0, "objects[0].checksum")},
		},
		{
			name:   "short digest",
			mutate: func(m *flagspec.Document) { m.Objects[0].Checksum.Value = "ab" },
			want:   []problem{obj(flagspec.CodeInvalidChecksum, nameCheckoutFlags, 0, "objects[0].checksum")},
		},
		{
			name:   "upper digest",
			mutate: func(m *flagspec.Document) { m.Objects[0].Checksum.Value = strings.ToUpper(abcSum) },
			want:   []problem{obj(flagspec.CodeInvalidChecksum, nameCheckoutFlags, 0, "objects[0].checksum")},
		},
		{
			name:   "limit option",
			mutate: func(*flagspec.Document) {},
			opts:   []flagspec.ValidateOption{flagspec.WithMaxObjects(1)},
			want:   []problem{docProblem(flagspec.CodeTooManyObjects, "objects")},
		},
		{
			name:   "raised limit option",
			mutate: func(*flagspec.Document) {},
			opts:   []flagspec.ValidateOption{flagspec.WithMaxObjects(2)},
		},
		{
			name:   "non positive option keeps the default",
			mutate: func(*flagspec.Document) {},
			opts:   []flagspec.ValidateOption{flagspec.WithMaxObjects(0)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			m := validDocument()
			tt.mutate(m)

			assert.Equal(t, tt.want, problemsOf(t, flagspec.Validate(m, tt.opts...)))
		})
	}
}

func TestDefaultMaxObjects(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 20000, flagspec.DefaultMaxObjects)

	document := validDocument()
	document.Objects = make([]flagspec.Object, flagspec.DefaultMaxObjects+1)

	var verr *flagspec.ValidationError

	require.ErrorAs(t, flagspec.Validate(document), &verr)
	assert.Equal(t, flagspec.CodeTooManyObjects, verr.Problems[0].Code)

	document.Objects = document.Objects[:flagspec.DefaultMaxObjects]
	require.ErrorAs(t, flagspec.Validate(document), &verr)
	assert.NotEqual(t, flagspec.CodeTooManyObjects, verr.Problems[0].Code)
}

func TestValidateHeaderErrors(t *testing.T) {
	t.Parallel()

	documentWith := func(apiVersion, kind string) error {
		m := validDocument()
		m.APIVersion, m.Kind = apiVersion, kind

		return flagspec.Validate(m)
	}

	setWith := func(apiVersion, kind string) error {
		d := validFlagSet()
		d.APIVersion, d.Kind = apiVersion, kind

		return flagspec.ValidateFlagSet(d, validDocument())
	}

	tests := []struct {
		err         error
		wantSpecial error
		name        string
	}{
		{documentWith(flagspec.APIVersion, "FlagSet"), flagspec.ErrWrongKind, "document of another kind"},
		{
			documentWith("semaphore/v2", flagspec.DocumentKindManifest),
			flagspec.ErrUnsupportedAPIVersion,
			"document of another version",
		},
		{setWith(flagspec.APIVersion, "Manifest"), flagspec.ErrWrongKind, "flag set of another kind"},
		{
			setWith("x", flagspec.DocumentKindFlagSet),
			flagspec.ErrUnsupportedAPIVersion,
			"flag set of another version",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, tt.err, tt.wantSpecial)
			require.ErrorIs(t, tt.err, flagspec.ErrInvalid, "a header failure is an invalid document too")

			var version *flagspec.UnsupportedVersionError

			var kind *flagspec.KindError

			switch {
			case errors.As(tt.err, &version):
				assert.Equal(t, flagspec.APIVersion, version.Supported)
				assert.NotEmpty(t, version.Got)
			case errors.As(tt.err, &kind):
				assert.NotEmpty(t, kind.Want)
				assert.NotEqual(t, kind.Want, kind.Got)
			default:
				assert.Fail(t, "a typed error is expected")
			}
		})
	}
}

func TestValidateFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate func(*flagspec.FlagSetFile)
		name   string
		want   []problem
		noMani bool
	}{
		{name: "valid flag set", mutate: func(*flagspec.FlagSetFile) {}},
		{name: "empty list is valid", mutate: func(d *flagspec.FlagSetFile) { d.FlagSets = nil }},
		{
			name:   "bad name",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[0].Name = "Up" },
			want:   []problem{set(flagspec.CodeInvalidName, "Up", 0, "flagSets[0].name")},
		},
		{
			name:   "the later flag set has the duplicate name problem",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[1].Name = d.FlagSets[0].Name },
			want:   []problem{set(flagspec.CodeDuplicateName, "checkout", 1, "flagSets[1].name")},
		},
		{
			name:   "no sources",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[0].Sources = nil },
			want:   []problem{set(flagspec.CodeMissingValue, "checkout", 0, "flagSets[0].sources")},
		},
		{
			name:   "unresolved source",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[0].Sources = []string{sourceNope} },
			want:   []problem{set(flagspec.CodeUnresolvedSource, "checkout", 0, "flagSets[0].sources[0]")},
		},
		{
			name:   "source of kind flagSets",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[0].Sources = []string{nameFlagSets} },
			want:   []problem{set(flagspec.CodeUnresolvedSource, "checkout", 0, "flagSets[0].sources[0]")},
		},
		{
			name:   "unresolved without a document",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[0].Sources = []string{sourceNope} },
			noMani: true,
		},
		{
			name:   "empty key",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[1].APIKeys = []string{""} },
			want:   []problem{set(flagspec.CodeInvalidValue, "no-keys-yet", 1, "flagSets[1].apiKeys[0]")},
		},
		{
			name:   "the first flag set keeps a duplicate key, the later one has the problem",
			mutate: func(d *flagspec.FlagSetFile) { d.FlagSets[1].APIKeys = d.FlagSets[0].APIKeys },
			want:   []problem{set(flagspec.CodeDuplicateKey, "no-keys-yet", 1, "flagSets[1].apiKeys[0]")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := validFlagSet()
			tt.mutate(doc)

			document := validDocument()
			if tt.noMani {
				document = nil
			}

			err := flagspec.ValidateFlagSet(doc, document)
			assert.Equal(t, tt.want, problemsOf(t, err))

			if err != nil {
				assert.NotContains(t, err.Error(), "key-checkout-one", "an API key is never printed")
			}
		})
	}
}

type flagCase struct {
	mutate func(flagspec.Flags)
	name   string
	want   []problem
}

func goodFlags() flagspec.Flags {
	return flagspec.Flags{"f": {
		Variations:  map[string]any{"a": 1, "b": 2},
		DefaultRule: &flagspec.Rule{Variation: new("a")},
		Targeting: []flagspec.Rule{
			{Query: new(queryXEq1), Percentage: map[string]float64{"a": 50, "b": 50}},
		},
	}}
}

func edit(flags flagspec.Flags, change func(*flagspec.Flag)) {
	flag := flags["f"]
	change(&flag)
	flags["f"] = flag
}

func runFlagCases(t *testing.T, cases []flagCase) {
	t.Helper()

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags := goodFlags()
			tt.mutate(flags)

			assert.Equal(t, tt.want, problemsOf(t, flagspec.ValidateFlags(flags)))
		})
	}
}

func TestValidateFlagsVariations(t *testing.T) {
	t.Parallel()

	runs := []flagCase{
		{name: "valid flags", mutate: func(flagspec.Flags) {}},
		{
			name:   "empty name",
			mutate: func(flags flagspec.Flags) { flags[""] = flags["f"] },
			want:   []problem{flagProblem(flagspec.CodeInvalidName, "", "")},
		},
		{
			name:   "no variations",
			mutate: func(flags flagspec.Flags) { edit(flags, func(x *flagspec.Flag) { x.Variations = nil }) },
			want: []problem{
				flagProblem(flagspec.CodeMissingValue, "f", "f.variations"),
				flagProblem(flagspec.CodeUndeclaredVariation, "f", "f.defaultRule.variation"),
				flagProblem(flagspec.CodeUndeclaredVariation, "f", "f.targeting[0].percentage.a"),
				flagProblem(flagspec.CodeUndeclaredVariation, "f", "f.targeting[0].percentage.b"),
			},
		},
		{
			name:   "no default rule",
			mutate: func(flags flagspec.Flags) { edit(flags, func(x *flagspec.Flag) { x.DefaultRule = nil }) },
			want:   []problem{flagProblem(flagspec.CodeMissingValue, "f", "f.defaultRule")},
		},
		{
			name: "converter alone is not a flag",
			mutate: func(flags flagspec.Flags) {
				flags["c"] = flagspec.Flag{Converter: new("kayenta")}
			},
			want: []problem{
				flagProblem(flagspec.CodeMissingValue, "c", "c.variations"),
				flagProblem(flagspec.CodeMissingValue, "c", "c.defaultRule"),
			},
		},
		{
			name:   "empty variation names are valid",
			mutate: func(flags flagspec.Flags) { flags["e"] = emptyNamedFlag() },
		},
		{
			name: "null variation",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) { x.Variations = map[string]any{"a": 1, "b": nil} })
			},
			want: []problem{flagProblem(flagspec.CodeInvalidValue, "f", "f.variations.b")},
		},
		{
			name: "mixed variation types",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) { x.Variations = map[string]any{"a": 1, "b": setTwo} })
			},
			want: []problem{flagProblem(flagspec.CodeInvalidValue, "f", "f.variations.b")},
		},
		{
			name: "ints and floats are one type",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) { x.Variations = map[string]any{"a": 1, "b": 2.5} })
			},
		},
	}

	runFlagCases(t, runs)
}

func TestValidateFlagsRules(t *testing.T) {
	t.Parallel()

	runs := []flagCase{
		{
			name: "undeclared default variation",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) { x.DefaultRule = &flagspec.Rule{Variation: new("z")} })
			},
			want: []problem{flagProblem(flagspec.CodeUndeclaredVariation, "f", "f.defaultRule.variation")},
		},
		{
			name: "undeclared percentage variation",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{{Query: new(queryXEq1), Percentage: map[string]float64{"z": 1}}}
				})
			},
			want: []problem{flagProblem(flagspec.CodeUndeclaredVariation, "f", "f.targeting[0].percentage.z")},
		},
		{
			name: "percentage above 100 is allowed",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{{Query: new(queryXEq1), Percentage: map[string]float64{"a": 101}}}
				})
			},
		},
		{
			name: "negative percentage",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{
						{Query: new(queryXEq1), Percentage: map[string]float64{"a": -1, "b": 5}},
					}
				})
			},
			want: []problem{flagProblem(flagspec.CodeInvalidValue, "f", "f.targeting[0].percentage.a")},
		},
		{
			name: "percentages that sum to zero",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{
						{Query: new(queryXEq1), Percentage: map[string]float64{"a": 0, "b": 0}},
					}
				})
			},
			want: []problem{flagProblem(flagspec.CodeInvalidValue, "f", "f.targeting[0].percentage")},
		},
		{
			name: "empty percentage map",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{{Query: new(queryXEq1), Percentage: map[string]float64{}}}
				})
			},
			want: []problem{flagProblem(flagspec.CodeInvalidValue, "f", "f.targeting[0].percentage")},
		},
		{
			name: "rule without outcome",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) { x.Targeting = []flagspec.Rule{{Query: new(queryXEq1)}} })
			},
			want: []problem{flagProblem(flagspec.CodeMissingValue, "f", "f.targeting[0]")},
		},
		{
			name: "rule without query",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) { x.Targeting = []flagspec.Rule{{Variation: new("a")}} })
			},
			want: []problem{flagProblem(flagspec.CodeMissingValue, "f", "f.targeting[0].query")},
		},
		{
			name: "a disabled rule needs nothing",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) { x.Targeting = []flagspec.Rule{{Disable: new(true)}} })
			},
		},
	}

	runFlagCases(t, runs)
}

func TestValidateFlagsRollouts(t *testing.T) {
	t.Parallel()

	runs := []flagCase{
		{
			name: "progressive without end",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{
						{Query: new(queryXEq1), ProgressiveRollout: &flagspec.ProgressiveRollout{
							Initial: &flagspec.ProgressiveRolloutStep{Variation: new("a")},
						}},
					}
				})
			},
			want: []problem{flagProblem(flagspec.CodeMissingValue, "f", "f.targeting[0].progressiveRollout")},
		},
		{
			name: "progressive without dates and variations",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{
						{Query: new(queryXEq1), ProgressiveRollout: &flagspec.ProgressiveRollout{
							Initial: &flagspec.ProgressiveRolloutStep{},
							End:     &flagspec.ProgressiveRolloutStep{},
						}},
					}
				})
			},
			want: []problem{
				flagProblem(flagspec.CodeMissingValue, "f", "f.targeting[0].progressiveRollout.initial.variation"),
				flagProblem(flagspec.CodeMissingValue, "f", "f.targeting[0].progressiveRollout.initial.date"),
				flagProblem(flagspec.CodeMissingValue, "f", "f.targeting[0].progressiveRollout.end.variation"),
				flagProblem(flagspec.CodeMissingValue, "f", "f.targeting[0].progressiveRollout.end.date"),
			},
		},
		{
			name: "progressive with reversed percentages and an undeclared variation",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{
						{Query: new(queryXEq1), ProgressiveRollout: &flagspec.ProgressiveRollout{
							Initial: &flagspec.ProgressiveRolloutStep{
								Variation:  new("a"),
								Date:       utctime.Ptr(*fixtureTime(2)),
								Percentage: new(50.0),
							},
							End: &flagspec.ProgressiveRolloutStep{
								Variation:  new("q"),
								Date:       utctime.Ptr(*fixtureTime(1)),
								Percentage: new(10.0),
							},
						}},
					}
				})
			},
			want: []problem{
				flagProblem(
					flagspec.CodeUndeclaredVariation,
					"f",
					"f.targeting[0].progressiveRollout.end.variation",
				),
				flagProblem(flagspec.CodeInvalidValue, "f", "f.targeting[0].progressiveRollout.end.percentage"),
			},
		},
		{
			// GO Feature Flag has no check of the order of the dates: the rule has no rollout to follow and an
			// evaluation of it fails; the engine warns about it
			name: "progressive with an end date that is not after the initial one is accepted",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.Targeting = []flagspec.Rule{
						{Query: new(queryXEq1), ProgressiveRollout: &flagspec.ProgressiveRollout{
							Initial: &flagspec.ProgressiveRolloutStep{
								Variation:  new("a"),
								Date:       utctime.Ptr(*fixtureTime(2)),
								Percentage: new(10.0),
							},
							End: &flagspec.ProgressiveRolloutStep{
								Variation:  new("b"),
								Date:       utctime.Ptr(*fixtureTime(1)),
								Percentage: new(50.0),
							},
						}},
					}
				})
			},
		},
		{
			name: "scheduled step without a date is accepted: it never applies",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.ScheduledRollout = []flagspec.ScheduledStep{
						{DefaultRule: &flagspec.Rule{Variation: new("b")}},
					}
				})
			},
			want: nil,
		},
		{
			name: "scheduled step with an undeclared variation",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.ScheduledRollout = []flagspec.ScheduledStep{
						{Date: utctime.Ptr(*fixtureTime(1)), DefaultRule: &flagspec.Rule{Variation: new("q")}},
					}
				})
			},
			want: []problem{
				flagProblem(flagspec.CodeUndeclaredVariation, "f", "f.scheduledRollout[0].defaultRule.variation"),
			},
		},
		{
			name: "scheduled step may update a named rule partially",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.ScheduledRollout = []flagspec.ScheduledStep{{
						Date:      utctime.Ptr(*fixtureTime(1)),
						Targeting: []flagspec.Rule{{Name: new("beta"), Percentage: map[string]float64{"a": 1}}},
					}}
				})
			},
		},
		{
			name: "scheduled step with its own variations",
			mutate: func(flags flagspec.Flags) {
				edit(flags, func(x *flagspec.Flag) {
					x.ScheduledRollout = []flagspec.ScheduledStep{{
						Date:        utctime.Ptr(*fixtureTime(1)),
						Variations:  map[string]any{"q": 1, "r": setTwo},
						DefaultRule: &flagspec.Rule{Variation: new("q")},
					}}
				})
			},
			want: []problem{flagProblem(flagspec.CodeInvalidValue, "f", "f.scheduledRollout[0].variations.r")},
		},
	}

	runFlagCases(t, runs)
}

// emptyNamedFlag declares a variation called "" and uses it; the engine accepts that.
func emptyNamedFlag() flagspec.Flag {
	return flagspec.Flag{
		Variations:  map[string]any{"": "x", "y": "z"},
		DefaultRule: &flagspec.Rule{Variation: new("")},
	}
}

const (
	sourceNope = "nope"
	setTwo     = "two"
)

const canaryKeyAcrossDocs = "canary-cross-document-key-77"

func docOf(sets ...flagspec.FlagSet) *flagspec.FlagSetFile {
	return &flagspec.FlagSetFile{FlagSets: sets}
}

func flagSetOf(name, key string) flagspec.FlagSet {
	set := flagspec.FlagSet{Name: name, Sources: []string{nameCheckoutFlags}}
	if key != "" {
		set.APIKeys = []string{key}
	}

	return set
}

func TestValidateFlagSetDocuments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		docs    []*flagspec.FlagSetFile
		want    []problem
		noMani  bool
	}{
		{name: "no documents", docs: nil},
		{
			name: "distinct names and keys across documents",
			docs: []*flagspec.FlagSetFile{docOf(flagSetOf("one", "k1")), docOf(flagSetOf("two", "k2"))},
		},
		{
			name: "same name in two documents: the later one has the problem",
			docs: []*flagspec.FlagSetFile{
				docOf(flagSetOf("one", "k1")),
				docOf(flagSetOf("two", "k2"), flagSetOf("one", "k3")),
			},
			want: []problem{set(flagspec.CodeDuplicateName, "one", 1, "documents[1].flagSets[1].name")},
		},
		{
			name: "same key in two documents is reported by position",
			docs: []*flagspec.FlagSetFile{
				docOf(flagSetOf("one", canaryKeyAcrossDocs)), docOf(flagSetOf("two", canaryKeyAcrossDocs)),
			},
			want: []problem{set(flagspec.CodeDuplicateKey, "two", 0, "documents[1].flagSets[0].apiKeys[0]")},
		},
		{
			name: "unresolved source in the second document",
			docs: []*flagspec.FlagSetFile{
				docOf(flagSetOf("one", "")), docOf(flagspec.FlagSet{Name: "two", Sources: []string{sourceNope}}),
			},
			want: []problem{set(flagspec.CodeUnresolvedSource, "two", 0, "documents[1].flagSets[0].sources[0]")},
		},
		{
			name: "without a document sources are not resolved",
			docs: []*flagspec.FlagSetFile{
				docOf(flagspec.FlagSet{Name: "two", Sources: []string{sourceNope}}),
			},
			noMani: true,
		},
		{
			name:    "a nil document",
			docs:    []*flagspec.FlagSetFile{nil},
			wantErr: flagspec.ErrNilDocument,
		},
		{
			name:    "a document of another kind is rejected whole",
			docs:    []*flagspec.FlagSetFile{{Kind: "Manifest"}},
			wantErr: flagspec.ErrWrongKind,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			document := validDocument()
			if tt.noMani {
				document = nil
			}

			err := flagspec.ValidateFlagSets(tt.docs, document)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			assert.Equal(t, tt.want, problemsOf(t, err))

			if err != nil {
				assert.NotContains(t, err.Error(), canaryKeyAcrossDocs, "a key is never printed")
			}
		})
	}
}
