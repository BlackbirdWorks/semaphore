package evaluate_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/evaluate"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// --timeout is in seconds, as its help says: a server that never answers ends the call no sooner than that.
func TestCmdEvaluate_TimeoutIsSeconds(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // never answers: the client gives up
	}))
	t.Cleanup(srv.Close)

	args := []string{
		kindFlag, "http", "--url", srv.URL + "/file", flagFlag, fixtures.FlagKeyTest, ctxFlag, targetingKeyUser123,
		"--timeout", "1",
	}

	var stdOut, stdErr bytes.Buffer

	start := time.Now()
	err := evaluate.Run(t.Context(), args, &helper.Streams{Stdout: &stdOut, Stderr: &stdErr})
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.GreaterOrEqual(t, elapsed, time.Second, "one second of timeout is one second, not one millisecond")
}

// A timeout that is negative, or too large to count in milliseconds, is a usage error.
func TestCmdEvaluate_TimeoutRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout string
	}{
		{name: "negative", timeout: "-1"},
		{name: "too large", timeout: "9223372036854775807"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			args := []string{
				kindFlag, "http", "--url", "http://127.0.0.1:1/x", flagFlag, fixtures.FlagKeyTest, "--timeout=" + tt.timeout,
			}

			var stdOut, stdErr bytes.Buffer

			err := evaluate.Run(t.Context(), args, &helper.Streams{Stdout: &stdOut, Stderr: &stdErr})

			require.ErrorIs(t, err, helper.ErrUsage)
			assert.ErrorContains(t, err, "timeout")
		})
	}
}
