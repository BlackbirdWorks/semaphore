package linter_test

import (
	"io/fs"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/linter"
	"github.com/blackbirdworks/semaphore/modules/core/legacy"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	yamlName    = "yaml"
	invalidJSON = "testdata/invalid.json"
	jsonName    = "json"
	tomlName    = "toml"
)

func TestLinter_Lint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		linter   linter.Linter
		wantErrs []string
	}{
		{
			name: "flag-config.yaml",
			linter: linter.Linter{
				InputFile:   "../../../testdata/flag-config.yaml",
				InputFormat: "YAML",
			},
			// the percentage keys False and True are booleans for YAML: the loader of the relay refuses the file
			wantErrs: []string{
				"../../../testdata/flag-config.yaml: the relay refuses the file: " +
					"flagspec: decode: test-flag.targeting[0].percentage: keys must be strings (line 10)",
			},
		},
		{
			name: "flag-config.json",
			linter: linter.Linter{
				InputFile:   "../../../testdata/flag-config.json",
				InputFormat: "JSON",
			},
			wantErrs: []string{},
		},
		{
			name: "flag-config.toml",
			linter: linter.Linter{
				InputFile:   "../../../testdata/flag-config.toml",
				InputFormat: "TOML",
			},
			wantErrs: []string{},
		},
		{
			name: "invalid yaml",
			linter: linter.Linter{
				InputFile:   "testdata/invalid.yaml",
				InputFormat: protocol.FormatYAML,
			},
			wantErrs: []string{
				"testdata/invalid.yaml: could not parse file (yaml): decoding the flags: " +
					"yaml: unmarshal errors:\n  flag \"test-flag\": line 7: " +
					"cannot unmarshal !!str \u0060toto\u0060 into map[string]float64",
			},
		},
		{
			name: "invalid json",
			linter: linter.Linter{
				InputFile:   invalidJSON,
				InputFormat: jsonName,
			},
			wantErrs: []string{
				"testdata/invalid.json: could not parse file (json): decoding the flags: " +
					"jsontext: invalid character ':' after top-level value after offset 11",
			},
		},
		{
			name: "invalid input format",
			linter: linter.Linter{
				InputFile:   invalidJSON,
				InputFormat: "swift",
			},
			wantErrs: []string{
				"testdata/invalid.json: could not parse file (yaml): decoding the flags: yaml: line 16: did not find expected key",
			},
		},
		{
			name: "invalid toml",
			linter: linter.Linter{
				InputFile:   "testdata/invalid.toml",
				InputFormat: tomlName,
			},
			wantErrs: []string{
				"testdata/invalid.toml: could not parse file (toml): decoding the flags: toml: basic strings cannot have new lines",
			},
		},
		{
			name: "no variation",
			linter: linter.Linter{
				InputFile:   "testdata/no-variation.yaml",
				InputFormat: protocol.FormatYAML,
			},
			wantErrs: []string{
				"testdata/no-variation.yaml: invalid flag flag: validating the flag: no variation available",
			},
		},
		{
			name: "no default rule",
			linter: linter.Linter{
				InputFile:   "testdata/no-default-rule.yaml",
				InputFormat: protocol.FormatYAML,
			},
			wantErrs: []string{
				"testdata/no-default-rule.yaml: invalid flag flag: validating the flag: missing default rule",
			},
		},
		{
			name: "invalid rule",
			linter: linter.Linter{
				InputFile:   "testdata/invalid-rule.yaml",
				InputFormat: protocol.FormatYAML,
			},
			wantErrs: []string{
				"testdata/invalid-rule.yaml: invalid flag flag: validating the flag: each targeting should have a query",
			},
		},
		{
			name:   "json flag name twice",
			linter: linter.Linter{InputFile: "testdata/duplicate.json", InputFormat: jsonName},
			wantErrs: []string{
				"testdata/duplicate.json: invalid flag flag: duplicate flag name, the flag is written twice " +
					"(repeated at byte offset 76)",
			},
		},
		{
			name:   "yaml member twice",
			linter: linter.Linter{InputFile: "testdata/duplicate.yaml", InputFormat: yamlName},
			wantErrs: []string{
				"testdata/duplicate.yaml: invalid flag flag: duplicate name in field flag.defaultRule (repeated at line 7)",
			},
		},
		{
			name:   "toml table twice",
			linter: linter.Linter{InputFile: "testdata/duplicate.toml", InputFormat: tomlName},
			wantErrs: []string{
				"testdata/duplicate.toml: invalid flag flag: duplicate name in field flag.defaultRule (repeated at line 6)",
			},
		},
		{
			name:   "toml keys of one field that differ only in case, as the relay refuses them",
			linter: linter.Linter{InputFile: "testdata/case-variant.toml", InputFormat: tomlName},
			wantErrs: []string{
				"testdata/case-variant.toml: flag \"flag\": the keys \"variation\" and \"Variation\" name the same " +
					"field and differ only in case",
			},
		},
		{
			name:   "yaml repeat and a wrongly typed flag",
			linter: linter.Linter{InputFile: "testdata/duplicate-and-invalid.yaml", InputFormat: yamlName},
			wantErrs: []string{
				"testdata/duplicate-and-invalid.yaml: invalid flag g: duplicate name in field g.defaultRule " +
					"(repeated at line 7)",
				"testdata/duplicate-and-invalid.yaml: could not parse file (yaml): decoding the flags: " +
					"yaml: unmarshal errors: flag \"h\": line 10: " +
					"cannot unmarshal !!int \u00605\u0060 into map[string]*interface {}",
			},
		},
		{
			name:   "yaml integer above int64 in a variation, as the loader of the relay refuses it",
			linter: linter.Linter{InputFile: "testdata/uint64-variation.yaml", InputFormat: yamlName},
			wantErrs: []string{
				"testdata/uint64-variation.yaml: the relay refuses the file: flagspec: invalid document: " +
					"flag.variations.a: must have a value of a supported type, not null",
			},
		},
		{
			name:   "json integer above int64 in a variation, as the loader of the relay refuses it",
			linter: linter.Linter{InputFile: "testdata/uint64-variation.json", InputFormat: jsonName},
			wantErrs: []string{
				"testdata/uint64-variation.json: the relay refuses the file: flagspec: invalid document: " +
					"flag.variations.a: must have a value of a supported type, not null",
			},
		},
		{
			name:   "toml integer above int64 in a variation",
			linter: linter.Linter{InputFile: "testdata/uint64-variation.toml", InputFormat: tomlName},
			wantErrs: []string{"testdata/uint64-variation.toml: could not parse file (toml): decoding the flags: " +
				"flag \"flag\": toml: decimal number is too large to fit in a 64-bit signed integer"},
		},
		{
			name: "invalid file",
			linter: linter.Linter{
				InputFile:   "testdata/unknown.yaml",
				InputFormat: protocol.FormatYAML,
			},
			wantErrs: []string{"impossible to find config file testdata/unknown.yaml"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotErrs := make([]string, 0)
			for _, err := range tt.linter.Lint() {
				gotErrs = append(gotErrs, err.Error())
			}

			assert.Equal(t, tt.wantErrs, gotErrs)
		})
	}
}

// The words of a JSON type error are the ones of the standard library, which changes between Go versions: the test
// reads the parts that do not.
func TestLinter_Lint_JSONRepeatAndTypeError(t *testing.T) {
	t.Parallel()

	file := "testdata/duplicate-and-invalid.json"
	errs := (&linter.Linter{InputFile: file, InputFormat: jsonName}).Lint()
	require.Len(t, errs, 2)
	assert.Equal(t,
		file+": invalid flag g: duplicate name in field g.defaultRule (repeated at byte offset 72)", errs[0].Error())
	assert.True(
		t,
		strings.HasPrefix(errs[1].Error(), file+`: could not parse file (json): decoding the flags: flag "h": json: `),
	)
	assert.Contains(t, errs[1].Error(), `within "/h/variations"`)
}

// The file is read through the ReadFile seam and a legacy file name goes to the injected warner, not to the default
// logger.
func TestLinter_Seams(t *testing.T) {
	t.Parallel()

	var kinds []string

	lint := linter.Linter{
		ReadFile: func(string) ([]byte, error) { return []byte("{}"), nil },
		Warner:   legacy.NewWarner(func(kind, _ string) { kinds = append(kinds, kind) }),
		// an explicit path: no legacy name, and the fake file is the file
		InputFile: "/fake/flags.yaml", InputFormat: yamlName,
	}

	assert.Empty(t, lint.Lint())
	assert.Empty(t, kinds)

	missing := linter.Linter{
		ReadFile: func(name string) ([]byte, error) {
			return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		},
		InputFile: "/fake/none.yaml", InputFormat: yamlName,
	}

	errs := missing.Lint()
	require.Len(t, errs, 1)
	assert.ErrorContains(t, errs[0], "impossible to find config file /fake/none.yaml")
}
