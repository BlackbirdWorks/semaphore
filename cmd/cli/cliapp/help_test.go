package cliapp_test

import (
	"embed"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

const (
	helpFlag                  = "--help"
	flagEffective             = "--effective"
	cmdEvaluate               = "evaluate"
	cmdLint                   = "lint"
	cmdGenerate               = "generate"
	cmdManifest               = "manifest"
	cmdPrint                  = "print"
	helpRootFixture           = "help_root.txt"
	helpConfigValidateFixture = "help_config_validate.txt"
	errUnknownFlagStderr      = "  ERROR   error executing command: usage: unknown flag --not-a-flag\n"
)

func unwrapped(text string) string {
	return strings.Join(strings.Fields(text), " ")
}

func TestHelpOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantFixture string
		args        []string
	}{
		{name: "root", args: []string{helpFlag}, wantFixture: helpRootFixture},
		{name: "evaluate help", args: []string{cmdEvaluate, helpFlag}, wantFixture: "help_evaluate.txt"},
		{name: "lint help", args: []string{cmdLint, helpFlag}, wantFixture: "help_lint.txt"},
		{name: "generate", args: []string{cmdGenerate, helpFlag}, wantFixture: "help_generate.txt"},
		{
			name:        "generate manifest",
			args:        []string{cmdGenerate, cmdManifest, helpFlag},
			wantFixture: "help_generate_manifest.txt",
		},
		{name: "config", args: []string{cmdConfig, helpFlag}, wantFixture: "help_config.txt"},
		{
			name:        "config validate",
			args:        []string{cmdConfig, cmdValidate, helpFlag},
			wantFixture: helpConfigValidateFixture,
		},
		{
			name:        "config print",
			args:        []string{cmdConfig, cmdPrint, helpFlag},
			wantFixture: "help_config_print.txt",
		},
		{name: "publish", args: []string{cmdPublish, helpFlag}, wantFixture: "help_publish.txt"},
		{
			name:        "publish verify",
			args:        []string{cmdPublish, cmdVerify, helpFlag},
			wantFixture: "help_publish_verify.txt",
		},
		{
			name:        "publish rollback",
			args:        []string{cmdPublish, "rollback", helpFlag},
			wantFixture: "help_publish_rollback.txt",
		},
		{
			name:        "publish promote",
			args:        []string{cmdPublish, "promote", helpFlag},
			wantFixture: "help_publish_promote.txt",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stdout, stderr, code := runCLIClean(t, nil, tt.args...)
			assert.Equal(t, 0, code)
			assert.Empty(t, stderr)
			fixture.Assert(t, fixturesFS, tt.wantFixture, stdout)
		})
	}
}

func TestHelpIndependentOfTerminalWidth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		columns     string
		wantFixture string
		args        []string
		exact       bool
	}{
		{name: "root COLUMNS=40", columns: "COLUMNS=40", args: []string{helpFlag}, wantFixture: helpRootFixture},
		{
			name:        "root COLUMNS=80",
			columns:     "COLUMNS=80",
			args:        []string{helpFlag},
			wantFixture: helpRootFixture,
			exact:       true,
		},
		{
			name:        "root COLUMNS=200",
			columns:     "COLUMNS=200",
			args:        []string{helpFlag},
			wantFixture: helpRootFixture,
			exact:       true,
		},
		{
			name:        "config validate COLUMNS=40",
			columns:     "COLUMNS=40",
			args:        []string{cmdConfig, cmdValidate, helpFlag},
			wantFixture: helpConfigValidateFixture,
		},
		{
			name:        "config validate COLUMNS=80",
			columns:     "COLUMNS=80",
			args:        []string{cmdConfig, cmdValidate, helpFlag},
			wantFixture: helpConfigValidateFixture,
			exact:       true,
		},
		{
			name:        "config validate COLUMNS=200",
			columns:     "COLUMNS=200",
			args:        []string{cmdConfig, cmdValidate, helpFlag},
			wantFixture: helpConfigValidateFixture,
			exact:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stdout, stderr, code := runCLIClean(t, []string{tt.columns}, tt.args...)
			assert.Equal(t, 0, code)
			assert.Empty(t, stderr)

			want := fixture.ReadString(t, fixturesFS, tt.wantFixture)
			if tt.exact {
				assert.Equal(t, want, stdout)
			} else {
				assert.Equal(t, unwrapped(want), unwrapped(stdout))
			}
		})
	}
}

func TestUsageErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantFixture string
		wantStderr  string
		args        []string
		wantExit    int
	}{
		{
			name:        "unknown flag on root",
			args:        []string{unknownFlag},
			wantFixture: "err_unknown_flag_root.txt",
			wantExit:    1,
		},
		{
			name:        "unknown flag on config validate",
			args:        []string{cmdConfig, cmdValidate, unknownFlag},
			wantFixture: "err_unknown_flag_config_validate.txt",
			wantExit:    1,
		},
		{
			name:       "unknown flag on config print",
			args:       []string{cmdConfig, cmdPrint, unknownFlag},
			wantStderr: errUnknownFlagStderr,
			wantExit:   1,
		},
		{
			name:       "unknown flag on evaluate",
			args:       []string{cmdEvaluate, unknownFlag},
			wantStderr: errUnknownFlagStderr,
			wantExit:   1,
		},
		{
			name:       "unknown flag on lint",
			args:       []string{cmdLint, unknownFlag},
			wantStderr: errUnknownFlagStderr,
			wantExit:   1,
		},
		{
			name:       "unknown flag on generate manifest",
			args:       []string{cmdGenerate, cmdManifest, unknownFlag},
			wantStderr: errUnknownFlagStderr,
			wantExit:   1,
		},
		{
			name:        "unknown flag on publish",
			args:        []string{cmdPublish, unknownFlag},
			wantFixture: "err_unknown_flag_publish.txt",
			wantExit:    1,
		},
		{
			name:       "unknown flag on publish verify",
			args:       []string{cmdPublish, cmdVerify, unknownFlag},
			wantStderr: errUnknownFlagStderr,
			wantExit:   1,
		},
		{
			name:        "missing file arg on config validate",
			args:        []string{cmdConfig, cmdValidate},
			wantFixture: "err_missing_arg_config_validate.txt",
			wantExit:    1,
		},
		{
			name:        "missing file arg on config print",
			args:        []string{cmdConfig, cmdPrint, flagEffective},
			wantFixture: "err_missing_arg_config_print.txt",
			wantExit:    1,
		},
		{
			name:       "missing --effective flag on config print",
			args:       []string{cmdConfig, cmdPrint, "somefile.yaml"},
			wantStderr: "  ERROR   error executing command: usage: --effective is required\n",
			wantExit:   1,
		},
		{
			name:        "missing dir arg on publish",
			args:        []string{cmdPublish},
			wantFixture: "err_missing_arg_publish.txt",
			wantExit:    1,
		},
		{
			name:        "missing required flag on generate manifest",
			args:        []string{cmdGenerate, cmdManifest, flagConfig, "../evaluate/testdata/flag.goff.yaml"},
			wantFixture: "err_missing_flag_generate_manifest.txt",
			wantExit:    1,
		},
		{
			name:       "missing subcommand on generate",
			args:       []string{cmdGenerate},
			wantStderr: "  ERROR   error executing command: usage: expected \"manifest\"\n",
			wantExit:   1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stdout, stderr, code := runCLIClean(t, nil, tt.args...)
			assert.Equal(t, tt.wantExit, code)
			assert.Empty(t, stdout)

			if tt.wantFixture != "" {
				fixture.Assert(t, fixturesFS, tt.wantFixture, stderr)

				return
			}

			assert.Equal(t, tt.wantStderr, stderr)
		})
	}
}
