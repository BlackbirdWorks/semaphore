package polling_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// lockedBuffer is a log sink that the lanes and the test both touch.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n, err := b.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("log buffer: %w", err)
	}

	return n, nil
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// A store that stalls for ever does not hold the lane: the pass is abandoned at the pass timeout, the failure is
// logged once and shows in the stats, nothing is delivered in between (the previous state stays), and the next pass
// runs and recovers, with one more line.
func TestSource_Run_PassTimeoutAbandonsAStalledPass(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const (
			passTimeout = 10 * time.Minute
			interval    = time.Minute
		)

		store := slowOf(map[string]string{setsPrefix + "a.yaml": setA, fileA: flagFile(1)})
		logs := &lockedBuffer{}

		src, err := polling.New(&polling.Config{
			Backends:      map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
			Sources:       []polling.SourceSpec{sourceSpec()},
			Concurrency:   2,
			DisableJitter: true,
			PollInterval:  interval,
			BackoffMax:    interval,
			PassTimeout:   passTimeout,
			Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
		})
		require.NoError(t, err)

		out := make(chan flagsource.Event, 4096)
		done := make(chan error, 1)
		ctx := t.Context()

		go func() { done <- src.Run(ctx, out) }()

		synctest.Wait()
		require.Equal(t, uint64(1), src.Stats().Passes, "the first pass reads everything")

		for len(out) > 0 {
			<-out
		}

		store.setDelay(time.Hour)
		time.Sleep(interval + passTimeout - time.Nanosecond)
		synctest.Wait()
		assert.Equal(t, uint64(0), src.Stats().Failures, "the pass is still inside its bound")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		stats := src.Stats()
		assert.Equal(t, uint64(1), stats.Failures)
		assert.Contains(t, stats.LastError, "abandoned")
		assert.Equal(t, 1, strings.Count(logs.String(), "the pass failed"), "one line for the failure")
		assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(drainEvents(out)),
			"only the incomplete mark: no set is replaced or gone, the previous state stays")

		store.setDelay(0)
		time.Sleep(2 * interval)
		synctest.Wait()

		stats = src.Stats()
		assert.Empty(t, stats.LastError, "the next pass ran and succeeded")
		assert.Equal(t, 1, strings.Count(logs.String(), "the pass failed"))
		assert.Equal(t, 1, strings.Count(logs.String(), "flag source recovered"))
	})
}
