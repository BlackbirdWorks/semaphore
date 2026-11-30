package soakapp_test

import (
	"bytes"
	"embed"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/loadtest/cmd/soak/soakapp"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

func TestHelpOutput(t *testing.T) {
	t.Parallel()

	help := fixture.ReadString(t, fixturesFS, "help.txt")

	tests := []struct {
		name       string
		wantStdout string
		args       []string
		wantCode   int
	}{
		{name: "long help", args: []string{"--help"}, wantStdout: help, wantCode: 0},
		{name: "short help", args: []string{"-h"}, wantStdout: help, wantCode: 0},
		{name: "legacy single-dash help", args: []string{"-help"}, wantStdout: help, wantCode: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			code := soakapp.Main(t.Context(), tt.args, &stdout, &stderr)
			assert.Equal(t, tt.wantCode, code)
			assert.Empty(t, stderr.String())
			assert.Equal(t, unwrapped(tt.wantStdout), unwrapped(stdout.String()))
		})
	}
}

func TestUnknownFlag(t *testing.T) {
	t.Parallel()

	unknownFlag := fixture.ReadString(t, fixturesFS, "unknown_flag.txt")
	help := fixture.ReadString(t, fixturesFS, "help.txt")

	tests := []struct {
		name     string
		wantText string
		args     []string
	}{
		{name: "double-dash unknown flag", args: []string{flagNope}, wantText: unknownFlag},
		{
			name:     "single-dash unknown flag",
			args:     []string{"-nope"},
			wantText: "soak: invalid command line: unknown flag -n, did you mean \"-h\"?\n\n" + help,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			code := soakapp.Main(t.Context(), tt.args, &stdout, &stderr)
			assert.Equal(t, 2, code)
			assert.Empty(t, stdout.String())
			assert.Equal(t, unwrapped(tt.wantText), unwrapped(stderr.String()))
		})
	}
}

// unwrapped collapses every run of white space, so that terminal width wrapping does not affect comparisons.
func unwrapped(text string) string { return strings.Join(strings.Fields(text), " ") }
