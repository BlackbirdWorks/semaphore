package evaluate_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/evaluate"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// --timeout is in seconds, as its help says, and the configuration of the retriever counts milliseconds: check mode
// prints the configuration that the command builds, so the unit is read without a call and without a wait.
func TestCmdEvaluate_TimeoutIsSeconds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout string
		want    string
	}{
		{name: "one second", timeout: "1", want: `"Timeout": 1000`},
		{name: "five seconds", timeout: "5", want: `"Timeout": 5000`},
		{name: "five thousand seconds", timeout: "5000", want: `"Timeout": 5000000`},
		{name: "none", timeout: "0", want: `"Timeout": 0`},
		{name: "the largest", timeout: "9223372036", want: `"Timeout": 9223372036000`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			args := []string{
				"--kind=http", "--url=http://127.0.0.1:1/file", flagFlag, fixtures.FlagKeyTest, ctxFlag,
				targetingKeyUser123, checkModeFlag, "--timeout", tt.timeout,
			}

			var stdOut, stdErr bytes.Buffer

			err := evaluate.Run(t.Context(), args, &helper.Streams{Stdout: &stdOut, Stderr: &stdErr})

			require.NoError(t, err)
			assert.Contains(t, stdOut.String(), tt.want)
		})
	}
}

// A timeout that is negative, or too large to count in milliseconds, is a usage error.
func TestCmdEvaluate_TimeoutRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout string
	}{
		{name: "negative", timeout: "-1"},
		{name: "one past the largest", timeout: "9223372037"},
		{name: "too large", timeout: "9223372036854775807"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			args := []string{
				"--kind=http", "--url=http://127.0.0.1:1/x", flagFlag, fixtures.FlagKeyTest, "--timeout=" + tt.timeout,
			}

			var stdOut, stdErr bytes.Buffer

			err := evaluate.Run(t.Context(), args, &helper.Streams{Stdout: &stdOut, Stderr: &stdErr})

			require.ErrorIs(t, err, helper.ErrUsage)
			assert.ErrorContains(t, err, "timeout")
		})
	}
}
