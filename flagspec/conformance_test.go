package flagspec_test

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const vectors = "testdata/v1"

// The names of the frozen documents, spelled as the files spell them.
const (
	frozenKindManifest = "Manifest"
	frozenSource       = "checkout-flags"
	frozenYAML         = "yaml"
	frozenSetCheckout  = "checkout"
	frozenSetEmpty     = "no-keys-yet"
	frozenFlagCheckout = "new-checkout"
	frozenOff          = "off"
)

// vector is a decoded conformance vector.
type vector struct {
	document *flagspec.Document
	set      *flagspec.FlagSetFile
	segments *flagspec.SegmentsDocument
	// manifestFile names the file of the document that a flag-set vector is validated against
	manifestFile string
	flags        flagspec.Flags
	unknown      []string
}

// load decodes one vector. Flag-set vectors are resolved against valid/manifest-basic.yaml by validate.
func load(t *testing.T, path string) (*vector, error) {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err)

	base := filepath.Base(path)
	format := strings.TrimPrefix(filepath.Ext(base), ".")
	out := &vector{document: nil, set: nil, segments: nil, flags: nil, unknown: nil}

	switch {
	case strings.HasPrefix(base, "manifest-"):
		var info flagspec.DecodeInfo

		out.document, info, err = flagspec.Unmarshal(data)
		out.unknown = info.UnknownFields
	case strings.HasPrefix(base, "segments-"):
		var info flagspec.DecodeInfo

		out.segments, info, err = flagspec.UnmarshalSegments(data)
		out.unknown = info.UnknownFields
	case strings.HasPrefix(base, "flagset-"):
		var info flagspec.DecodeInfo

		out.set, info, err = flagspec.UnmarshalFlagSet(data)
		out.unknown = info.UnknownFields
	default:
		var info flagspec.DecodeInfo

		out.flags, info, err = flagspec.UnmarshalFlags(data, format)
		out.unknown = info.UnknownFields
	}

	out.manifestFile = "manifest-basic.yaml"
	if strings.HasPrefix(base, "flagset-segments") {
		out.manifestFile = "manifest-segments.yaml"
	}

	if err != nil {
		return out, fmt.Errorf("unmarshal flags: %w", err)
	}

	return out, nil
}

func (v *vector) validate(t *testing.T) error {
	t.Helper()

	switch {
	case v.segments != nil:
		callErr := flagspec.ValidateSegments(v.segments)
		if callErr != nil {
			return fmt.Errorf("validate segments: %w", callErr)
		}

		return nil
	case v.document != nil:
		callErr := flagspec.Validate(v.document)
		if callErr != nil {
			return fmt.Errorf("validate: %w", callErr)
		}

		return nil
	case v.set != nil:
		raw, err := os.ReadFile(filepath.Join(vectors, "valid", v.manifestFile))
		require.NoError(t, err)

		document, _, err := flagspec.Unmarshal(raw)
		require.NoError(t, err)

		callErr := flagspec.ValidateFlagSet(v.set, document)
		if callErr != nil {
			return fmt.Errorf("validate flag set: %w", callErr)
		}

		return nil
	default:
		callErr := flagspec.ValidateFlags(v.flags)
		if callErr != nil {
			return fmt.Errorf("validate flags: %w", callErr)
		}

		return nil
	}
}

// marshal writes a document or a flag-set vector back in YAML: the documents that the relay builds itself.
func (v *vector) marshal() ([]byte, error) {
	if v.document != nil {
		got, err := flagspec.Marshal(v.document)
		if err != nil {
			return got, fmt.Errorf("marshal: %w", err)
		}

		return got, nil
	}

	got, err := flagspec.MarshalFlagSet(v.set)
	if err != nil {
		return got, fmt.Errorf("marshal flag set: %w", err)
	}

	return got, nil
}

// check decodes and validates one vector the way the relay does and returns the unknown fields and the first
// error.
func check(t *testing.T, path string) ([]string, error) {
	t.Helper()

	decoded, err := load(t, path)
	if err != nil {
		return nil, err
	}

	return decoded.unknown, decoded.validate(t)
}

func vectorFiles(t *testing.T, dir string) []string {
	t.Helper()

	all, err := filepath.Glob(filepath.Join(vectors, dir, "*"))
	require.NoError(t, err)

	var files []string

	for _, file := range all {
		if ext := filepath.Ext(file); ext == extYAML || ext == extJSON {
			files = append(files, file)
		}
	}

	require.NotEmpty(t, files)

	return files
}

func TestConformanceValid(t *testing.T) {
	t.Parallel()

	for _, file := range vectorFiles(t, "valid") {
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()

			unknown, err := check(t, file)
			require.NoError(t, err)
			assert.Empty(t, unknown)
		})
	}
}

// TestConformanceValidRoundTrip writes every valid document and flag-set vector back in YAML and reads it again:
// the result is the same document, and writing it twice gives the same bytes.
func TestConformanceValidRoundTrip(t *testing.T) {
	t.Parallel()

	for _, file := range vectorFiles(t, "valid") {
		base := filepath.Base(file)
		if !strings.HasPrefix(base, "manifest-") && !strings.HasPrefix(base, "flagset-") {
			continue
		}

		t.Run(base, func(t *testing.T) {
			t.Parallel()

			first, err := load(t, file)
			require.NoError(t, err)

			written, err := first.marshal()
			require.NoError(t, err)

			path := filepath.Join(t.TempDir(), strings.TrimSuffix(base, filepath.Ext(base))+extYAML)
			require.NoError(t, os.WriteFile(path, written, 0o600))

			second, err := load(t, path)
			require.NoError(t, err)
			assert.Equal(t, first.document, second.document)
			assert.Equal(t, first.set, second.set)
			assert.Empty(t, second.unknown)

			again, err := second.marshal()
			require.NoError(t, err)
			assert.Equal(t, string(written), string(again))
		})
	}
}

func TestConformanceInvalid(t *testing.T) {
	t.Parallel()

	sentinels := map[string]error{
		"ErrWrongKind":             flagspec.ErrWrongKind,
		"ErrUnsupportedAPIVersion": flagspec.ErrUnsupportedAPIVersion,
		"ErrInvalid":               flagspec.ErrInvalid,
		"ErrDecode":                flagspec.ErrDecode,
	}

	for _, file := range vectorFiles(t, "invalid") {
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()

			side, err := os.ReadFile(file + ".error")
			require.NoError(t, err)

			lines := strings.Split(strings.TrimSpace(string(side)), "\n")
			require.Len(t, lines, 2)

			want, ok := sentinels[lines[0]]
			require.True(t, ok, "unknown error class %q", lines[0])

			_, err = check(t, file)
			require.ErrorIs(t, err, want)
			assert.Contains(t, err.Error(), lines[1])
		})
	}
}

func TestConformanceForwardCompatible(t *testing.T) {
	t.Parallel()

	for _, file := range vectorFiles(t, "forward-compatible") {
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()

			degraded, degradedErr := os.ReadFile(file + ".degraded")
			if degradedErr == nil {
				checkDegradedVector(t, file, degraded)

				return
			}

			require.ErrorIs(t, degradedErr, os.ErrNotExist)

			side, err := os.ReadFile(file + ".unknown")
			require.NoError(t, err)

			unknown, err := check(t, file)
			require.NoError(t, err)
			assert.Equal(t, strings.Fields(string(side)), unknown)
		})
	}
}

func checkDegradedVector(t *testing.T, file string, sidecar []byte) {
	t.Helper()

	var wantLines []string

	for line := range strings.SplitSeq(string(sidecar), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			wantLines = append(wantLines, trimmed)
		}
	}

	require.NotEmpty(t, wantLines)

	unknown, err := check(t, file)
	assert.Empty(t, unknown)

	valErr, ok := errors.AsType[*flagspec.ValidationError](err)
	require.True(t, ok, "expected *ValidationError, got %v", err)
	require.Len(t, valErr.Problems, len(wantLines))

	for i, line := range wantLines {
		fields := strings.Fields(line)
		require.Len(t, fields, 4)

		prob := valErr.Problems[i]
		assert.Equal(t, flagspec.EntryKind(fields[0]), prob.Kind)
		assert.Equal(t, fields[1], prob.Name)
		assert.Equal(t, flagspec.Code(fields[2]), prob.Code)
		assert.Equal(t, fields[3], prob.Path)
		assert.Equal(t, flagspec.EntryObject, prob.Kind)
		assert.Equal(t, flagspec.CodeUnsupportedVersion, prob.Code)
	}
}

// TestConformanceVectorsAreAllExercised fails when a vector directory is empty or thin, when a file is neither a
// vector nor the sidecar of one (a misspelled extension would otherwise never run), when a vector has no
// expectation sidecar or a sidecar has no vector, when a name has no known type prefix, and when the README
// does not mention a vector.
func TestConformanceVectorsAreAllExercised(t *testing.T) {
	t.Parallel()

	readme, err := os.ReadFile(filepath.Join(vectors, "README.md"))
	require.NoError(t, err)

	tests := []struct {
		dir      string
		sidecars []string
		min      int
	}{
		{"valid", nil, 15},
		{"invalid", []string{".error"}, 20},
		{"forward-compatible", []string{".unknown", ".degraded"}, 3},
	}

	for _, tt := range tests {
		t.Run(tt.dir, func(t *testing.T) {
			t.Parallel()

			entries, readErr := os.ReadDir(filepath.Join(vectors, tt.dir))
			require.NoError(t, readErr)

			names := map[string]bool{}
			for _, entry := range entries {
				names[entry.Name()] = true
			}

			loaded := 0

			for name := range names {
				ext := filepath.Ext(name)

				switch {
				case ext == extYAML || ext == extJSON:
					loaded++

					assert.Regexp(t, `^(manifest|flagset|segments|flags)-`, name, "a vector needs a type prefix")
					assert.Contains(t, string(readme), name, "the README must describe every vector")
					assertVectorSidecars(t, tt.dir, name, tt.sidecars, names)
				case slices.Contains(tt.sidecars, ext):
					assert.True(t, names[strings.TrimSuffix(name, ext)], "%s has no vector", name)
				default:
					assert.Fail(t, "not a vector and not a sidecar", name)
				}
			}

			assert.Len(t, vectorFiles(t, tt.dir), loaded, "every vector is loaded by the conformance tests")
			assert.GreaterOrEqual(t, loaded, tt.min)
		})
	}
}

func assertVectorSidecars(t *testing.T, dir, name string, sidecars []string, names map[string]bool) {
	t.Helper()

	if len(sidecars) == 0 {
		return
	}

	matches := 0

	for _, sideExt := range sidecars {
		if !names[name+sideExt] {
			continue
		}

		matches++

		side, sideErr := os.ReadFile(filepath.Join(vectors, dir, name+sideExt))
		require.NoError(t, sideErr)
		assert.NotEmpty(t, strings.TrimSpace(string(side)), "%s has an empty %s sidecar", name, sideExt)
	}

	assert.Equal(t, 1, matches, "%s must have one sidecar of %v", name, sidecars)
}

// TestCompatVersion1 reads the documents of testdata/compat/v1, which were written by the marshallers of format
// version 1 and are frozen: they are never regenerated (unlike testdata/fixtures). Every later version of this
// package must still parse them to the same values and, for the documents the relay writes itself (the YAML
// document and flag set), write them back byte for byte. A change that needs a
// different byte here is a change of the wire format and needs a new directory, not an edit of this one.
func TestCompatVersion1(t *testing.T) {
	t.Parallel()

	tests := []struct { //nolint:govet // fieldalignment: the columns of the table are in reading order
		name string
		file string
		// read parses the document and returns the value and its re-marshalled bytes
		read      func(data []byte) (any, []byte, []string, error)
		wantValue any
	}{
		{
			"manifest yaml", fileManifestYAML, readDocument(flagspec.Marshal), wantDocumentV1(),
		},
		{
			"manifest json", "manifest.json", readDocument(nil), wantDocumentV1(),
		},
		{
			"flag set yaml", fileFlagSetYAML, readFlagSet(flagspec.MarshalFlagSet), wantFlagSetV1(),
		},
		{
			"flag set json", "flagset.json", readFlagSet(nil), wantFlagSetV1(),
		},
		{
			"segments yaml", "segments.yaml", readSegments(), wantSegmentsV1(),
		},
		{
			"segments json", "segments.json", readSegments(), wantSegmentsV1(),
		},
		{
			"flag file yaml", "flagfile.yaml", readFlags(flagspec.FormatYAML),
			wantFlagsV1(),
		},
		{
			"flag file json", "flagfile.json", readFlags(flagspec.FormatJSON),
			wantFlagsV1(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := os.ReadFile(filepath.Join("testdata", "compat", "v1", tt.file))
			require.NoError(t, err)

			got, again, unknown, err := tt.read(data)
			require.NoError(t, err)

			assert.Empty(t, unknown, "a frozen document has no field the reader does not know")
			assert.Equal(t, tt.wantValue, got)

			if again != nil {
				assert.Equal(t, string(data), string(again), "re-marshalled bytes")
			}
		})
	}
}

func readDocument(marshal func(*flagspec.Document) ([]byte, error)) func([]byte) (any, []byte, []string, error) {
	return func(data []byte) (any, []byte, []string, error) {
		doc, info, err := flagspec.Unmarshal(data)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("unmarshal: %w", err)
		}

		var out []byte

		if marshal != nil {
			out, err = marshal(doc)
		}

		return doc, out, info.UnknownFields, err
	}
}

func readFlagSet(
	marshal func(*flagspec.FlagSetFile) ([]byte, error),
) func([]byte) (any, []byte, []string, error) {
	return func(data []byte) (any, []byte, []string, error) {
		doc, info, err := flagspec.UnmarshalFlagSet(data)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("unmarshal flag set: %w", err)
		}

		var out []byte

		if marshal != nil {
			out, err = marshal(doc)
		}

		return doc, out, info.UnknownFields, err
	}
}

func readFlags(format string) func([]byte) (any, []byte, []string, error) {
	return func(data []byte) (any, []byte, []string, error) {
		flags, info, err := flagspec.UnmarshalFlags(data, format)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("unmarshal flags: %w", err)
		}

		return flags, nil, info.UnknownFields, nil
	}
}

// The expectations below are literals, on purpose: they must not move with the live fixtures or constants.

func frozenTime(day int) *time.Time {
	t := time.Date(2026, time.January, day, 3, 4, 5, 0, time.UTC)

	return &t
}

// wantDocumentV1 is the document that manifest.yaml and manifest.json hold.
func wantDocumentV1() *flagspec.Document {
	return &flagspec.Document{
		APIVersion: "semaphore/v1",
		Kind:       frozenKindManifest,
		Channel:    "stable",
		Generation: 7,
		CreatedAt:  frozenTime(2),
		Objects: []flagspec.Object{
			{
				Name:       frozenSource,
				Kind:       "flags",
				Connection: "flags-eu",
				Key:        "objects/sha256/29/2934fb49d6b38adef036c28fac69f188feae09259f3184e6d9cfbd0f35454fec.yaml",
				Format:     frozenYAML,
				Checksum: flagspec.Checksum{
					Algorithm: "sha256",
					Value:     "2934fb49d6b38adef036c28fac69f188feae09259f3184e6d9cfbd0f35454fec",
				},
				Size:      5,
				VersionID: "v1",
			},
			{
				Name:       "flagsets",
				Kind:       "flagSets",
				Connection: "control",
				Version:    1,
				Key:        "objects/sha256/06/069100af988b1eda7efb84e2964ebff7a05592a3aec9124a576d83a340fe1e0e.yaml",
				Format:     frozenYAML,
				Checksum: flagspec.Checksum{
					Algorithm: "sha256",
					Value:     "069100af988b1eda7efb84e2964ebff7a05592a3aec9124a576d83a340fe1e0e",
				},
				Size: 9,
			},
		},
	}
}

// wantFlagSetV1 is the flag-set document that flagset.yaml and flagset.json hold.
func wantFlagSetV1() *flagspec.FlagSetFile {
	return &flagspec.FlagSetFile{
		APIVersion: "semaphore/v1",
		Kind:       "FlagSet",
		FlagSets: []flagspec.FlagSet{
			{
				Name:    frozenSetCheckout,
				Sources: []string{frozenSource},
				APIKeys: []string{"key-checkout-one"},
			},
			{Name: frozenSetEmpty, Sources: []string{frozenSource}},
		},
	}
}

// wantFlagsV1 is the flag file that flagfile.yaml and flagfile.json hold.
func wantFlagsV1() flagspec.Flags {
	return flagspec.Flags{
		frozenFlagCheckout: {
			TrackEvents: new(false),
			Disable:     new(false),
			Version:     new("1.2"),
			Variations:  map[string]any{"on": true, frozenOff: false},
			Targeting: []flagspec.Rule{
				{
					Name: new("beta"), Query: new("beta eq true"), OnError: new("match"),
					Percentage: map[string]float64{"on": 100, frozenOff: 0},
				},
				{
					Name:  new("ramp"),
					Query: new(`country eq "FR"`),
					ProgressiveRollout: &flagspec.ProgressiveRollout{
						Initial: &flagspec.ProgressiveRolloutStep{
							Variation:  new(frozenOff),
							Percentage: new(0.0),
							Date:       flagspec.UTCPtr(*frozenTime(1)),
						},
						End: &flagspec.ProgressiveRolloutStep{
							Variation:  new("on"),
							Percentage: new(100.0),
							Date:       flagspec.UTCPtr(*frozenTime(2)),
						},
					},
				},
			},
			BucketingKey: new("targetingKey"),
			DefaultRule:  &flagspec.Rule{Variation: new(frozenOff)},
			ScheduledRollout: []flagspec.ScheduledStep{{
				Date:        flagspec.UTCPtr(*frozenTime(3)),
				DefaultRule: &flagspec.Rule{Variation: new("on")},
				Metadata:    map[string]any{"step": "full"},
			}},
			Experimentation: &flagspec.Experimentation{
				Start: flagspec.UTCPtr(*frozenTime(4)),
				End:   flagspec.UTCPtr(*frozenTime(5)),
			},
			Metadata: map[string]any{"owner": "payments", "ratio": 1.5, "tags": []any{"yes", "007"}},
		},
		"banner": {
			Variations:  map[string]any{"a": "yes", "b": "no", "c": 0.5, "d": "2026-01-01"},
			DefaultRule: &flagspec.Rule{Variation: new("a")},
		},
	}
}

func readSegments() func([]byte) (any, []byte, []string, error) {
	return func(data []byte) (any, []byte, []string, error) {
		doc, info, err := flagspec.UnmarshalSegments(data)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("unmarshal segments: %w", err)
		}

		return doc, nil, info.UnknownFields, nil
	}
}

func wantSegmentsV1() *flagspec.SegmentsDocument {
	return &flagspec.SegmentsDocument{
		APIVersion: flagspec.APIVersion, Kind: flagspec.DocumentKindSegments,
		Segments: []flagspec.SegmentDefinition{
			{Name: "beta-testers", Members: []string{"alice", "bob"}},
			{Name: "nobody-yet", Members: []string{}, OnError: "notMember"},
			{
				Name: "churned", Connection: segConnection, Key: "semaphore:segment:{churned}",
				Version: &flagspec.SegmentVersion{Key: "semaphore:segment:churned:version", Interval: "5s"},
			},
			{
				Name:       "staff",
				Connection: segConnection,
				Mode:       flagspec.SegmentModeLookup,
				Key:        "staff:",
				Layout:     segKeys,
				MissingKey: flagspec.SegmentMissingUnknown,
				Version:    &flagspec.SegmentVersion{Value: "2026-11-27"},
				LRU: &flagspec.SegmentLRU{
					MaxEntries: new(50000), TTL: new(flagspec.Duration(30 * time.Second)),
				},
			},
		},
	}
}

func anyPtr(v any) *any { return new(v) }

func at(day int) *time.Time { return fixtureTime(day) }

// TestEngineEquivalence writes flags with the tags of their types, loads them with the engine's loader and compares
// with the engine's own structs, field by field and after conversion: the types of this package mirror the engine's.
func TestEngineEquivalence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flags flagspec.Flags
		want  map[string]dto.DTO
		name  string
	}{
		{
			name: "plain flag with every scalar",
			flags: flagspec.Flags{"f": {
				TrackEvents: new(false), Disable: new(true), Version: new("v2"), BucketingKey: new("user"),
				Variations:  map[string]any{"on": true, variationOff: false},
				DefaultRule: &flagspec.Rule{Variation: new(variationOff)},
				Metadata:    map[string]any{keyOwner: "me", "n": 3, "nested": map[string]any{"k": textYes}},
			}},
			want: map[string]dto.DTO{"f": {
				TrackEvents: new(false), Disable: new(true), Version: new("v2"), BucketingKey: new("user"),
				Variations:      &map[string]*any{"on": anyPtr(true), variationOff: anyPtr(false)},
				DefaultRule:     &flagdef.Rule{VariationResult: new(variationOff)},
				Metadata:        &map[string]any{keyOwner: "me", "n": 3, "nested": map[string]any{"k": textYes}},
				Converter:       nil,
				Rules:           nil,
				Scheduled:       nil,
				Experimentation: nil,
				SpanAttributes:  nil,
			}},
		},
		{
			name: "arbitrary variation values and targeting",
			flags: flagspec.Flags{"g": {
				Variations: map[string]any{
					"s": "007",
					"i": 7,
					"f": 1.5,
					"m": map[string]any{"a": "on"},
					"l": []any{"y", 1},
					"z": nil,
				},
				Targeting: []flagspec.Rule{
					{Name: new("r1"), Query: new(`key eq "a"`), Variation: new("s")},
					{
						Name:       new("r2"),
						Query:      new(queryBeta),
						Percentage: map[string]float64{"s": 20.5, "i": 79.5},
						Disable:    new(true),
					},
				},
				DefaultRule: &flagspec.Rule{Percentage: map[string]float64{"s": 0, "i": 100}},
			}},
			want: map[string]dto.DTO{"g": {
				Variations: &map[string]*any{
					"s": anyPtr("007"),
					"i": anyPtr(7),
					"f": anyPtr(1.5),
					"m": anyPtr(map[string]any{"a": "on"}),
					"l": anyPtr([]any{"y", 1}),
					"z": nil,
				},
				Rules: &[]flagdef.Rule{
					{Name: new("r1"), Query: new(`key eq "a"`), VariationResult: new("s")},
					{
						Name:        new("r2"),
						Query:       new(queryBeta),
						Percentages: &map[string]float64{"s": 20.5, "i": 79.5},
						Disable:     new(true),
					},
				},
				DefaultRule:     &flagdef.Rule{Percentages: &map[string]float64{"s": 0, "i": 100}},
				TrackEvents:     nil,
				Disable:         nil,
				Version:         nil,
				Converter:       nil,
				BucketingKey:    nil,
				Scheduled:       nil,
				Experimentation: nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			}},
		},
		{
			name: "rollouts",
			flags: flagspec.Flags{"h": {
				Variations: map[string]any{"a": "a", "b": "b"},
				Targeting: []flagspec.Rule{
					{Name: new("ramp"), Query: new(queryXEq1), ProgressiveRollout: &flagspec.ProgressiveRollout{
						Initial: &flagspec.ProgressiveRolloutStep{
							Variation:  new("a"),
							Percentage: new(0.0),
							Date:       flagspec.UTCPtr(*at(1)),
						},
						End: &flagspec.ProgressiveRolloutStep{
							Variation:  new("b"),
							Percentage: new(100.0),
							Date:       flagspec.UTCPtr(*at(2)),
						},
					}},
				},
				DefaultRule: &flagspec.Rule{Variation: new("a")},
				ScheduledRollout: []flagspec.ScheduledStep{{
					Date: flagspec.UTCPtr(*at(3)), Disable: new(true), Version: new("v3"), BucketingKey: new("k"),
					Variations:      map[string]any{"a": 1},
					Targeting:       []flagspec.Rule{{Name: new("r"), Variation: new("a")}},
					DefaultRule:     &flagspec.Rule{Variation: new("b")},
					Experimentation: &flagspec.Experimentation{Start: flagspec.UTCPtr(*at(4))},
					Metadata:        map[string]any{"m": 1},
					TrackEvents:     new(true),
				}},
				Experimentation: &flagspec.Experimentation{
					Start: flagspec.UTCPtr(*at(5)),
					End:   flagspec.UTCPtr(*at(6)),
				},
			}},
			want: map[string]dto.DTO{"h": {
				Variations: &map[string]*any{"a": anyPtr("a"), "b": anyPtr("b")},
				Rules: &[]flagdef.Rule{
					{Name: new("ramp"), Query: new(queryXEq1), ProgressiveRollout: &flagdef.ProgressiveRollout{
						Initial: &flagdef.ProgressiveRolloutStep{
							Variation:  new("a"),
							Percentage: new(0.0),
							Date:       flagspec.UTCPtr(*at(1)),
						},
						End: &flagdef.ProgressiveRolloutStep{
							Variation:  new("b"),
							Percentage: new(100.0),
							Date:       flagspec.UTCPtr(*at(2)),
						},
					}},
				},
				DefaultRule:     &flagdef.Rule{VariationResult: new("a")},
				Scheduled:       &[]flagdef.ScheduledStep{wantScheduledStep()},
				Experimentation: &dto.ExperimentationDto{Start: flagspec.UTCPtr(*at(5)), End: flagspec.UTCPtr(*at(6))},
				TrackEvents:     nil,
				Disable:         nil,
				Version:         nil,
				Converter:       nil,
				BucketingKey:    nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			}},
		},
		{
			name: "explicit empty values stay distinct from absent ones",
			flags: flagspec.Flags{"e": {
				Version: new(""), BucketingKey: new(""), Converter: new(""),
				Variations: map[string]any{"": "x", "y": "z"},
				Targeting: []flagspec.Rule{
					{Name: new(""), Query: new(""), Variation: new("")},
				},
				DefaultRule: &flagspec.Rule{Variation: new("")},
			}, "absent": {Variations: map[string]any{"a": 1}}},
			want: map[string]dto.DTO{"e": {
				Version: new(""), BucketingKey: new(""), Converter: new(""),
				Variations: &map[string]*any{"": anyPtr("x"), "y": anyPtr("z")},
				Rules: &[]flagdef.Rule{
					{Name: new(""), Query: new(""), VariationResult: new("")},
				},
				DefaultRule:     &flagdef.Rule{VariationResult: new("")},
				TrackEvents:     nil,
				Disable:         nil,
				Scheduled:       nil,
				Experimentation: nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			}, "absent": {
				Variations:      &map[string]*any{"a": anyPtr(1)},
				TrackEvents:     nil,
				Disable:         nil,
				Version:         nil,
				Converter:       nil,
				Rules:           nil,
				BucketingKey:    nil,
				DefaultRule:     nil,
				Scheduled:       nil,
				Experimentation: nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			}},
		},
		{
			name:  "converter",
			flags: flagspec.Flags{"k": {Converter: new("kayenta")}},
			want: map[string]dto.DTO{"k": {
				Converter:       new("kayenta"),
				TrackEvents:     nil,
				Disable:         nil,
				Version:         nil,
				Variations:      nil,
				Rules:           nil,
				BucketingKey:    nil,
				DefaultRule:     nil,
				Scheduled:       nil,
				Experimentation: nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b, err := yaml.Marshal(tt.flags)
			require.NoError(t, err)

			got, err := dto.ConvertToFlagStruct(b, flagspec.FormatYAML)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			for name := range got {
				want, have := tt.want[name], got[name]
				assert.Equal(t, want.Convert(), have.Convert(), "converted flag %s", name)
			}

			// The JSON form loads the same flags: compare with the engine's own JSON form of the expected flags.
			j, err := jsonv2.Marshal(tt.flags, jsonkit.Wire())
			require.NoError(t, err)

			viaJSON, err := dto.ConvertToFlagStruct(j, flagspec.FormatJSON)
			require.NoError(t, err)

			wantJSON, err := jsonv2.Marshal(tt.want, jsonkit.Wire())
			require.NoError(t, err)

			wantViaJSON, err := dto.ConvertToFlagStruct(wantJSON, flagspec.FormatJSON)
			require.NoError(t, err)
			assert.Equal(t, wantViaJSON, viaJSON)
		})
	}
}

// TestEngineFlagFilesRoundTrip loads every flag file under the repository testdata with the engine, reads it with
// this package, writes the types back with their tags and loads the result again: the engine sees the same flags
// and this package knows every field of the file.
func TestEngineFlagFilesRoundTrip(t *testing.T) {
	t.Parallel()

	var files []string

	root := filepath.Join("..", "testdata")
	require.NoError(t, filepath.WalkDir(root, func(path string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		switch filepath.Ext(path) {
		case extYAML, ".yml", extJSON, ".toml":
			files = append(files, path)
		}

		return nil
	}))
	require.NotEmpty(t, files)

	rejected := map[string]bool{}

	for _, path := range files {
		data, err := os.ReadFile(path)
		require.NoError(t, err)

		format := strings.TrimPrefix(filepath.Ext(path), ".")
		name := filepath.ToSlash(strings.TrimPrefix(path, root))

		engine, err := dto.ConvertToFlagStruct(data, format)
		if err != nil {
			rejected[name] = true

			continue
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			asYAML, yamlErr := yaml.Marshal(engine)
			require.NoError(t, yamlErr)

			flags, info, decodeErr := flagspec.UnmarshalFlags(asYAML, flagspec.FormatYAML)
			require.NoError(t, decodeErr)
			assert.Empty(t, info.UnknownFields, "the engine file has fields this package does not model")

			out, marshalErr := yaml.Marshal(flags)
			require.NoError(t, marshalErr)

			again, convertErr := dto.ConvertToFlagStruct(out, flagspec.FormatYAML)
			require.NoError(t, convertErr)
			assert.Equal(t, engine, again)

			outJSON, jsonErr := jsonv2.Marshal(flags, jsonkit.Wire())
			require.NoError(t, jsonErr)

			viaJSON, convertJSONErr := dto.ConvertToFlagStruct(outJSON, flagspec.FormatJSON)
			require.NoError(t, convertJSONErr)
			assert.Len(t, viaJSON, len(engine))
		})
	}

	// The files that the engine's own loader rejects (flag state dumps, files that are invalid on purpose).
	assert.Equal(t, map[string]bool{
		"/client/all_flags/marshal_json/error_in_flag_0.json":        true,
		"/client/all_flags/marshal_json/module_not_init.json":        true,
		"/client/all_flags/marshal_json/offline.json":                true,
		"/client/all_flags/marshal_json/valid_multiple_types.json":   true,
		"/client/get_flagstates/marshal_json/all_flags.json":         true,
		"/client/get_flagstates/marshal_json/valid_flag1_flag4.json": true,
		"/internal/dto/rollout.json":                                 true,
		"/internal/dto/rollout.toml":                                 true,
		"/internal/dto/rollout.yaml":                                 true,
		"/invalid-flag-config.json":                                  true,
	}, rejected)
}

// yamlNames returns the yaml field names of a struct, flattening inline embedded structs and skipping "-".
func yamlNames(typ reflect.Type) map[string]bool {
	names := map[string]bool{}

	for field := range typ.Fields() {
		if field.Anonymous {
			for name := range yamlNames(field.Type) {
				names[name] = true
			}

			continue
		}

		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name != "" && name != "-" {
			names[name] = true
		}
	}

	return names
}

// TestEngineFieldParity fails when the engine gains a field that this package does not model (or the package
// grows a field the engine does not read). exclude lists the fields that are left out on purpose.
func TestEngineFieldParity(t *testing.T) {
	t.Parallel()

	tests := []struct { //nolint:govet // fieldalignment: the columns of the table are in reading order
		name    string
		engine  reflect.Type
		ours    reflect.Type
		exclude map[string]string
	}{
		{"flag", reflect.TypeFor[dto.DTO](), reflect.TypeFor[flagspec.Flag](), nil},
		{"rule", reflect.TypeFor[flagdef.Rule](), reflect.TypeFor[flagspec.Rule](), nil},
		{
			"progressive rollout",
			reflect.TypeFor[flagdef.ProgressiveRollout](),
			reflect.TypeFor[flagspec.ProgressiveRollout](),
			nil,
		},
		{
			"progressive step",
			reflect.TypeFor[flagdef.ProgressiveRolloutStep](),
			reflect.TypeFor[flagspec.ProgressiveRolloutStep](),
			nil,
		},
		{
			"experimentation",
			reflect.TypeFor[dto.ExperimentationDto](),
			reflect.TypeFor[flagspec.Experimentation](),
			nil,
		},
		{
			"experimentation of a step",
			reflect.TypeFor[flagdef.ExperimentationRollout](),
			reflect.TypeFor[flagspec.Experimentation](),
			nil,
		},
		{
			"scheduled step", reflect.TypeFor[flagdef.ScheduledStep](), reflect.TypeFor[flagspec.ScheduledStep](),
			map[string]string{
				"scheduledRollout": "a step does not nest another schedule in the format",
				"spanAttributes":   "the span attributes belong to the flag: a step does not change them",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			engine, ours := yamlNames(tt.engine), yamlNames(tt.ours)

			for n := range engine {
				if _, skip := tt.exclude[n]; skip {
					continue
				}

				assert.True(t, ours[n], "engine field %q has no counterpart in flagspec", n)
			}

			for n := range ours {
				assert.True(t, engine[n], "flagspec field %q is not an engine field", n)
			}
		})
	}
}

// wantScheduledStep is the engine form of the scheduled step of the "rollouts" case.
func wantScheduledStep() flagdef.ScheduledStep {
	var step flagdef.ScheduledStep

	step.Date = flagspec.UTCPtr(*at(3))
	step.Disable = new(true)
	step.Version = new("v3")
	step.BucketingKey = new("k")
	step.TrackEvents = new(true)
	step.Variations = &map[string]*any{"a": anyPtr(1)}
	step.Rules = &[]flagdef.Rule{{Name: new("r"), VariationResult: new("a")}}
	step.DefaultRule = &flagdef.Rule{VariationResult: new("b")}
	step.Experimentation = &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(*at(4))}
	step.Metadata = &map[string]any{"m": 1}

	return step
}
