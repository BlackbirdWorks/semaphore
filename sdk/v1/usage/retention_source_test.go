package usage_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// announced is a retention source with a fixed answer that counts its reads.
type announced struct {
	err   error
	note  usage.Retentions
	reads atomic.Int64
	found bool
}

// flaky is a retention source that fails until it is told to work.
type flaky struct {
	works atomic.Bool
	reads atomic.Int64
}

// slowSource blocks every read until it is told to go on, and ignores the context of the read.
type slowSource struct {
	release chan struct{}
	failing atomic.Bool
	reads   atomic.Int64
}

func (a *announced) Retentions(context.Context) (usage.Retentions, bool, error) {
	a.reads.Add(1)

	return a.note, a.found, a.err
}

func TestClient_RetentionSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantHorizon time.Time
		source      *announced
		name        string
		opts        []usage.Option
		wantReads   int64
	}{
		{
			name:        "announced",
			source:      &announced{found: true, note: usage.Retentions{LastUsed: 48 * time.Hour}},
			wantHorizon: now().Add(-48 * time.Hour),
			wantReads:   1,
		},
		{
			name:        "told wins over announced",
			source:      &announced{found: true, note: usage.Retentions{LastUsed: 48 * time.Hour}},
			opts:        []usage.Option{usage.WithLastUsedRetention(24 * time.Hour)},
			wantHorizon: now().Add(-24 * time.Hour),
			wantReads:   1,
		},
		{name: "no note: as if told nothing, asked again", source: &announced{}, wantReads: 2},
		{name: "unreadable: as if told nothing, no error, asked again", source: &announced{err: errBoom}, wantReads: 2},
		{name: "announced never prunes", source: &announced{found: true}, wantReads: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := append([]usage.Option{usage.WithRetentionSource(tt.source)}, tt.opts...)
			with := newRig(opts...)

			for range 2 {
				horizon, err := with.client.Horizon(t.Context())
				require.NoError(t, err)
				assert.Equal(t, tt.wantHorizon, horizon)
			}

			assert.Equal(t, tt.wantReads, tt.source.reads.Load(), "the note is read until a read works, then once")
		})
	}
}

func (f *flaky) Retentions(context.Context) (usage.Retentions, bool, error) {
	f.reads.Add(1)

	if !f.works.Load() {
		return usage.Retentions{}, false, errBoom
	}

	return usage.Retentions{LastUsed: 48 * time.Hour}, true, nil
}

// A read of the note that fails (or whose context ended) does not end the learning for good: the first call after the
// store answers learns the retentions.
func TestClient_RetentionSourceRecovers(t *testing.T) {
	t.Parallel()

	source := &flaky{}
	with := newRig(usage.WithRetentionSource(source))

	horizon, err := with.client.Horizon(t.Context())
	require.NoError(t, err)
	assert.True(t, horizon.IsZero(), "nothing is known while the source fails")

	source.works.Store(true)

	horizon, err = with.client.Horizon(t.Context())
	require.NoError(t, err)
	assert.Equal(t, now().Add(-48*time.Hour), horizon)

	_, err = with.client.Horizon(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int64(2), source.reads.Load(), "one failed read, one that worked, none after it")
}

func (s *slowSource) Retentions(context.Context) (usage.Retentions, bool, error) {
	s.reads.Add(1)
	<-s.release

	if s.failing.Load() {
		return usage.Retentions{}, false, errBoom
	}

	return usage.Retentions{LastUsed: 48 * time.Hour}, true, nil
}

// A caller that waits for a source that does not answer leaves at the end of its own context, with its error.
func TestClient_RetentionSourceBlockedHoldsNoCaller(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		source := &slowSource{release: make(chan struct{})}
		with := newRig(usage.WithRetentionSource(source))

		const callers = 32

		errs := make(chan error, callers)

		for range callers {
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()

				_, err := with.client.Horizon(ctx)
				errs <- err
			}()
		}

		time.Sleep(time.Second) // fake time: every caller is past its deadline, the source still blocks

		for range callers {
			require.ErrorIs(t, <-errs, context.DeadlineExceeded)
		}

		assert.Equal(t, int64(1), source.reads.Load(), "one read serves every caller that waited")

		close(source.release)
		synctest.Wait()

		horizon, err := with.client.Horizon(t.Context())
		require.NoError(t, err)
		assert.Equal(t, now().Add(-48*time.Hour), horizon, "the read that ended after its callers left still counts")
	})
}

// Callers that wait for a read that fails share its failure: one read per failed attempt.
func TestClient_RetentionSourceFailureIsReadOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		source := &slowSource{release: make(chan struct{})}
		source.failing.Store(true)

		with := newRig(usage.WithRetentionSource(source))

		const callers = 32

		errs := make(chan error, callers)

		for range callers {
			go func() {
				_, err := with.client.Horizon(t.Context())
				errs <- err
			}()
		}

		synctest.Wait() // every caller waits for the one read

		assert.Equal(t, int64(1), source.reads.Load())

		close(source.release)
		synctest.Wait()

		for range callers {
			require.NoError(t, <-errs, "a failed read is not an error of the call")
		}

		assert.Equal(t, int64(1), source.reads.Load(), "the failure of one read served all 32 callers")

		source.failing.Store(false)

		horizon, err := with.client.Horizon(t.Context())
		require.NoError(t, err)
		assert.Equal(t, now().Add(-48*time.Hour), horizon)
		assert.Equal(t, int64(2), source.reads.Load(), "the next call after the failure asks again")
	})
}

// A history call asks the source once: the retention it reads is the one that the window of that call uses, and a
// source that fails is not asked a second time by the same call.
func TestClient_HistoryReadsTheNoteOncePerCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		daily bool
	}{
		{name: "the hourly series"},
		{name: "the daily series", daily: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := &flaky{}
			with := newRig(usage.WithRetentionSource(source))

			require.NoError(t, historyCall(t, with.client, tt.daily))
			assert.Equal(t, int64(1), source.reads.Load(), "one read for the call, and its window follows from it")

			require.NoError(t, historyCall(t, with.client, tt.daily))
			assert.Equal(t, int64(2), source.reads.Load(), "a failed read is retried by the next call, once")
		})
	}
}

// historyCall asks for the series of the flag of the rig, hourly or daily.
func historyCall(t *testing.T, client *usage.Client, daily bool) error {
	t.Helper()

	var err error

	if daily {
		_, err = client.FlagsDaily(t.Context(), usage.Flag{FlagSet: "a", Key: "f"})
	} else {
		_, err = client.FlagsHourly(t.Context(), usage.Flag{FlagSet: "a", Key: "f"})
	}

	if err != nil {
		return fmt.Errorf("the history of the flag: %w", err)
	}

	return nil
}
