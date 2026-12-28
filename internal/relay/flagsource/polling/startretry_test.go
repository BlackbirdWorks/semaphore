package polling_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// A source that was never read waits a short, doubling time after a failed pass while the start deadline has not
// passed; every other failed pass keeps the backoff of the poll interval.
func TestSource_Run_StartRetry(t *testing.T) {
	t.Parallel()

	const (
		sec   = time.Second
		usual = 2 * time.Minute
	)

	tests := []struct {
		name      string
		want      []time.Duration // the waits after the failed passes
		deadline  time.Duration   // from the start; zero is no start deadline
		readFirst bool
	}{
		{
			name: "never read", deadline: time.Minute,
			want: []time.Duration{sec, 2 * sec, 4 * sec, 8 * sec, 16 * sec, 30 * sec},
		},
		{
			name: "half of what is left, to keep a try", deadline: 10 * sec,
			want: []time.Duration{sec, 2 * sec, 4 * sec, 5 * sec},
		},
		{name: "at least a second", deadline: sec, want: []time.Duration{sec, sec}},
		{name: "no start deadline", want: []time.Duration{usual}},
		{name: "a deadline that is over", deadline: -sec, want: []time.Duration{usual}},
		{name: "read once", deadline: time.Minute, readFirst: true, want: []time.Duration{usual}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				sched := newWaitScheduler()
				store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
				store.failList, store.failErr = !tt.readFirst, errDown

				src := newSource(t, store, func(c *polling.Config) {
					c.Scheduler, c.DisableJitter = sched, true
					if tt.deadline != 0 {
						c.StartDeadline = time.Now().Add(tt.deadline)
					}
				})

				run := start(t, src)

				if tt.readFirst {
					<-sched.waits

					store.mu.Lock()
					store.failList = true
					store.mu.Unlock()

					sched.release <- struct{}{}
				}

				got := make([]time.Duration, 0, len(tt.want))

				for i := range tt.want {
					if i > 0 {
						sched.release <- struct{}{}
					}

					got = append(got, <-sched.waits)
				}

				run.stop(t)

				assert.Equal(t, tt.want, got)
			})
		})
	}
}
