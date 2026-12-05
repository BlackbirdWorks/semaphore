package stream_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The line of the log about refused streams comes once a minute of elapsed time: the system clock set back an hour
// does not hold the next line back for an hour.
func TestLimiter_Acquire_LogPaceIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		var out bytes.Buffer

		limiter := stream.NewLimiter(
			stream.WithMaxStreams(1),
			stream.WithLogger(slog.New(slog.NewTextHandler(&out, nil))),
		)

		slot, _, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
		require.True(t, ok)

		defer slot.Release()

		refuse := func() int {
			_, _, taken := limiter.Acquire(t.Context(), stream.TransportSSE)
			require.False(t, taken)

			return strings.Count(out.String(), "change streams refused")
		}

		assert.Equal(t, 1, refuse(), "the first refusal is logged")
		assert.Equal(t, 1, refuse(), "the second, in the same minute, is not")

		control.StepWall(-time.Hour)
		control.StepElapsed(time.Minute)

		assert.Equal(t, 2, refuse(), "a minute of elapsed time passed")
	})
}
