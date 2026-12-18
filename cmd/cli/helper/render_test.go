package helper_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
)

// The names of the environment variables that the colour depends on.
const (
	envNoColor    = "NO_COLOR"
	envTerm       = "TERM"
	envForceColor = "FORCE_COLOR"
)

func TestColorEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		env  map[string]string
		name string
		want bool
	}{
		{name: "empty environment", env: nil, want: true},
		{name: "NO_COLOR", env: map[string]string{envNoColor: "1"}, want: false},
		{name: "CLICOLOR zero", env: map[string]string{"CLICOLOR": "0"}, want: false},
		{name: "dumb terminal", env: map[string]string{envTerm: "dumb"}, want: false},
		{
			name: "dumb terminal with true colour",
			env:  map[string]string{envTerm: "dumb", "COLORTERM": "truecolor"},
			want: true,
		},
		{name: "256 colours", env: map[string]string{envTerm: "xterm-256color"}, want: true},
		{name: "FORCE_COLOR off", env: map[string]string{envForceColor: "0", envTerm: "xterm"}, want: false},
		{name: "FORCE_COLOR none", env: map[string]string{envForceColor: "None"}, want: false},
		{name: "FORCE_COLOR beats NO_COLOR", env: map[string]string{envForceColor: "1", envNoColor: "1"}, want: true},
		{
			name: "CLICOLOR_FORCE beats NO_COLOR",
			env:  map[string]string{"CLICOLOR_FORCE": "1", envNoColor: "1"},
			want: true,
		},
		{name: "CLICOLOR_FORCE zero", env: map[string]string{"CLICOLOR_FORCE": "0", envNoColor: "1"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.ColorEnabled(func(key string) string { return tt.env[key] }))
		})
	}
}

func TestRenderLine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		level     helper.Level
		text      string
		want      string
		withColor bool
	}{
		{
			name:      "info",
			level:     helper.InfoLevel,
			text:      "hi",
			withColor: true,
			want:      "\x1b[30;46m  INFO   \x1b[0m \x1b[96mhi\x1b[0m",
		},
		{
			name:      "status is printed like info",
			level:     helper.StatusLevel,
			text:      "hi",
			withColor: true,
			want:      "\x1b[30;46m  INFO   \x1b[0m \x1b[96mhi\x1b[0m",
		},
		{
			name:      "warning",
			level:     helper.WarnLevel,
			text:      "hi",
			withColor: true,
			want:      "\x1b[30;43m WARNING \x1b[0m \x1b[33mhi\x1b[0m",
		},
		{
			name:      "error",
			level:     helper.ErrorLevel,
			text:      "hi",
			withColor: true,
			want:      "\x1b[30;101m  ERROR  \x1b[0m \x1b[91mhi\x1b[0m",
		},
		{name: "error without colour", level: helper.ErrorLevel, text: "hi", want: "  ERROR   hi"},
		{name: "default level is the text", level: helper.DefaultLevel, text: "hi\n", withColor: true, want: "hi\n"},
		{
			name: "second line", level: helper.ErrorLevel, text: "a\nb", withColor: true,
			want: "\x1b[30;101m  ERROR  \x1b[0m \x1b[91ma\x1b[0m\n\x1b[30;101m         \x1b[0m \x1b[91mb\x1b[0m",
		},
		{name: "second line without colour", level: helper.WarnLevel, text: "a\nb", want: " WARNING  a\n          b"},
		{name: "trailing newlines give one", level: helper.InfoLevel, text: "a\n\n", want: "  INFO    a\n"},
		{name: "empty text", level: helper.InfoLevel, text: "", withColor: true, want: "\x1b[30;46m  INFO   \x1b[0m "},
		{
			name:  "colour in the text is removed",
			level: helper.InfoLevel,
			text:  "\x1b[31mred\x1b[0m",
			want:  "  INFO    red",
		},
		{
			name:      "colour in the text is kept and restored",
			level:     helper.InfoLevel,
			text:      "\x1b[31mred\x1b[0m!",
			withColor: true,
			want:      "\x1b[30;46m  INFO   \x1b[0m \x1b[96m\x1b[31mred\x1b[0m\x1b[96m!\x1b[0m",
		},
		{name: "unfinished sequence stays", level: helper.InfoLevel, text: "\x1b[3x", want: "  INFO    \x1b[3x"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.RenderLine(tt.level, tt.text, tt.withColor))
		})
	}
}
