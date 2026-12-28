package polling_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// startRetryCase is a row of [TestSource_Run_StartRetry].
type startRetryCase struct {
	first    func(*memStore) // the store before the first pass
	then     func(*memStore) // the store after the first pass
	name     string
	want     []time.Duration // the waits after the passes, the first pass included
	deadline time.Duration   // from the start; zero is no start deadline
	jitter   float64         // what the random source answers
	noJitter bool            // the setting `jitter: 0`
	flags    bool            // the place is the `flags` block, not a source
}

// A source that was never read waits a short, doubling time after each pass while the start deadline has not passed,
// and never less than the store asked for; every other pass keeps its scheduled wait.
func TestSource_Run_StartRetry(t *testing.T) {
	t.Parallel()

	const (
		sec   = time.Second
		usual = 2 * time.Minute
		setF  = setsPrefix + "a.yaml"
	)

	asks := func(wait time.Duration) error {
		return &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonError, Retryable: true, Throttled: true, RetryAfter: wait,
		}
	}
	listFails := func(err error) func(*memStore) {
		return func(s *memStore) { s.failList, s.failErr = true, err }
	}
	reads := func(key string) func(*memStore) {
		return func(s *memStore) { s.failList, s.flaky[key] = false, true }
	}
	denies := func(key string) func(*memStore) {
		return func(s *memStore) { s.failList, s.denied[key] = false, true }
	}

	tests := []startRetryCase{
		{
			name: "never read", deadline: time.Minute, first: listFails(errDown), noJitter: true,
			want: []time.Duration{sec, 2 * sec, 4 * sec, 8 * sec, 16 * sec, 30 * sec},
		},
		{
			name: "half of what is left, to keep a try", deadline: 10 * sec, first: listFails(errDown), noJitter: true,
			want: []time.Duration{sec, 2 * sec, 4 * sec, 5 * sec},
		},
		{
			name: "at least a second", deadline: sec, first: listFails(errDown), noJitter: true,
			want: []time.Duration{sec, sec},
		},
		{name: "no start deadline", first: listFails(errDown), noJitter: true, want: []time.Duration{usual}},
		{
			name: "a deadline that is over", deadline: -sec, first: listFails(errDown), noJitter: true,
			want: []time.Duration{usual},
		},
		{
			name: "read once", deadline: time.Minute, then: listFails(errDown), noJitter: true,
			want: []time.Duration{time.Minute, usual},
		},
		{
			name: "read once, jitter turned off", deadline: time.Minute, then: listFails(errDown), jitter: 0.5,
			noJitter: true, want: []time.Duration{time.Minute, usual},
		},
		{
			name: "the flag set file cannot be read", deadline: time.Minute, first: reads(setF), noJitter: true,
			want: []time.Duration{sec, 2 * sec, 4 * sec},
		},
		{
			name: "the flag set file is denied", deadline: time.Minute, first: denies(setF), noJitter: true,
			want: []time.Duration{sec, 2 * sec, 4 * sec},
		},
		{
			name: "passes that work and read nothing still double", deadline: time.Minute,
			first: listFails(errDown), then: denies(setF), noJitter: true,
			want: []time.Duration{sec, 2 * sec, 4 * sec, 8 * sec},
		},
		{
			name: "no flag file of the flags block can be read", deadline: time.Minute, flags: true,
			first: reads(fileA), noJitter: true,
			want: []time.Duration{sec, 2 * sec, 4 * sec},
		},
		{
			name: "the flags block was read", deadline: time.Minute, flags: true, noJitter: true,
			want: []time.Duration{time.Minute},
		},
		{
			name: "the store asks for a wait", deadline: time.Minute, first: listFails(asks(20 * sec)), noJitter: true,
			want: []time.Duration{20 * sec, 20 * sec, 20 * sec, 20 * sec, 20 * sec, 30 * sec},
		},
		{
			name: "a wait over the backoff and the deadline", deadline: time.Minute,
			first: listFails(asks(3 * time.Minute)), noJitter: true,
			want: []time.Duration{3 * time.Minute, 3 * time.Minute},
		},
		{
			name: "a wait asked on a read", deadline: time.Minute, noJitter: true,
			first: func(s *memStore) { s.getErr = asks(20 * sec) },
			then:  func(s *memStore) { s.getErr, s.failList, s.failErr = nil, true, asks(20*sec) },
			want:  []time.Duration{20 * sec, 20 * sec},
		},
		{
			name: "the wait ends with the pass that asked", deadline: time.Minute,
			first: listFails(asks(20 * sec)), then: listFails(errDown), noJitter: true,
			want: []time.Duration{20 * sec, 2 * sec},
		},
		{
			name: "throttled with no wait", deadline: time.Minute, first: listFails(asks(0)), noJitter: true,
			want: []time.Duration{sec, 2 * sec},
		},
		{
			name: "jitter takes up to half", deadline: time.Minute, first: listFails(errDown), jitter: 0.5,
			want: []time.Duration{750 * time.Millisecond, 1500 * time.Millisecond, 3 * sec},
		},
		{
			name: "jitter never goes below the asked wait", deadline: time.Minute,
			first: listFails(asks(20 * sec)), jitter: 0.5,
			want: []time.Duration{20 * sec, 20 * sec},
		},
		{
			name: "jitter turned off", deadline: time.Minute, first: listFails(errDown), jitter: 0.5, noJitter: true,
			want: []time.Duration{sec, 2 * sec},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) { assert.Equal(t, tt.want, startWaits(t, &tt, time.Now())) })
		})
	}
}

// startWaits runs the source of a row, inside its bubble, and returns as many waits as the row wants. The start
// deadline of the row counts from now, the time of the bubble.
func startWaits(t *testing.T, row *startRetryCase, now time.Time) []time.Duration {
	t.Helper()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})

	if row.first != nil {
		row.first(store)
	}

	src := newSource(t, store, func(cfg *polling.Config) {
		cfg.Scheduler, cfg.DisableJitter = sched, row.noJitter
		cfg.Jitter = func() float64 { return row.jitter }

		if row.flags {
			cfg.Sources = nil
			cfg.Default = &flagsource.SetFile{
				APIKeys: []string{"k"},
				Flags:   []flagsource.Entry{{Connection: connSrc, Key: fileA}},
			}
		}

		if row.deadline != 0 {
			cfg.StartDeadline = now.Add(row.deadline)
		}
	})

	run := start(t, src)

	got := make([]time.Duration, 0, len(row.want))

	for i := range row.want {
		if i == 1 && row.then != nil {
			store.mu.Lock()
			row.then(store)
			store.mu.Unlock()
		}

		if i > 0 {
			sched.release <- struct{}{}
		}

		got = append(got, <-sched.waits)
	}

	run.stop(t)

	return got
}
