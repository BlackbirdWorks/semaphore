package flagruntime_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

const (
	firstCallback  = "first"
	secondCallback = "second-callback"
	lateCallback   = "late-callback"
)

// storedLog is what the functions given to OnStore saw, by name, in the order of the calls.
type storedLog struct {
	calls []string
	seen  []*flagruntime.Runtime
	mu    sync.Mutex
}

func (l *storedLog) record(name string) func(*flagruntime.Runtime) {
	return func(run *flagruntime.Runtime) {
		l.mu.Lock()
		defer l.mu.Unlock()

		l.calls = append(l.calls, name)
		l.seen = append(l.seen, run)
	}
}

func (l *storedLog) snapshot() ([]string, []*flagruntime.Runtime) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.calls...), append([]*flagruntime.Runtime(nil), l.seen...)
}

// OnStore calls its functions, in the order they were registered, with each runtime that is stored after they were
// registered, once the store was made (a reader that loads the runtime then sees the one that the function gets). A
// runtime that the engine refused is never stored, so it reaches none; a function registered later gets only the
// runtimes after it.
func TestHolder_OnStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		before    []string
		after     []string
		wantCalls []string
		veto      bool
	}{
		{name: "no function"},
		{name: "one function", before: []string{firstCallback}, wantCalls: []string{firstCallback, firstCallback}},
		{
			name: "two functions in the order of registration", before: []string{firstCallback, secondCallback},
			wantCalls: []string{firstCallback, secondCallback, firstCallback, secondCallback},
		},
		{
			name:      "a function registered between two swaps",
			before:    []string{firstCallback},
			after:     []string{lateCallback},
			wantCalls: []string{firstCallback, firstCallback, lateCallback},
		},
		{
			name:      "a swap that is refused reaches no function",
			before:    []string{firstCallback},
			veto:      true,
			wantCalls: []string{firstCallback},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var refuse sync.Once

			hooks := flagruntime.Hooks{}

			if tt.veto {
				hooks.BeforeSwap = func(*flagruntime.Runtime) error {
					var err error

					refuse.Do(func() { err = errRefused })

					return err
				}
			}

			r := newRig(t, hooks)
			log := &storedLog{}

			for _, name := range tt.before {
				r.holder.OnStore(log.record(name))
			}

			r.start()

			// with a veto the first content is the refused one
			r.feed(content(1, simpleObjs(t, 1)))

			if !tt.veto {
				for _, name := range tt.after {
					r.holder.OnStore(log.record(name))
				}
			}

			r.feed(content(2, simpleObjs(t, 2)))

			if tt.veto {
				_, seen := log.snapshot()

				require.Len(t, seen, 1, "only the second content was stored")
				assert.Same(t, r.holder.Load(), seen[0])
			} else if len(tt.wantCalls) > 0 {
				_, seen := log.snapshot()

				assert.Same(t, r.holder.Load(), seen[len(seen)-1], "the function got the runtime that is served")
			}

			calls, _ := log.snapshot()
			assert.Equal(t, tt.wantCalls, calls)
		})
	}
}
