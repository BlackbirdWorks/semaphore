package linter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/cli/linter"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const invalidJSON = "testdata/invalid.json"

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
			wantErrs: []string{},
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
				"testdata/invalid.yaml: could not parse file (yaml): decoding the flags: yaml: unmarshal errors:\n  line 7: " +
					"cannot unmarshal !!str \u0060toto\u0060 into map[string]float64",
			},
		},
		{
			name: "invalid json",
			linter: linter.Linter{
				InputFile:   invalidJSON,
				InputFormat: "json",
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
				InputFormat: "toml",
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
