package flagruntime_test

import (
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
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

// A function of OnStore that panics does not cut the swap short: the holder recovers it, logs it at the error level
// through the logger of the engine, calls the functions after it and lets the swap end, so the engine state and the
// status show the runtime that readers see, and the next reloads work.
func TestHolder_OnStore_Panic(t *testing.T) {
	t.Parallel()

	const panicLog = "a function of the holder panicked after a store"

	tests := []struct {
		name      string
		order     []string
		panicking map[string]bool
		wantCalls []string
	}{
		{
			name: "the only function panics", order: []string{firstCallback},
			panicking: map[string]bool{firstCallback: true},
			wantCalls: []string{firstCallback, firstCallback},
		},
		{
			name: "a function between two others panics", order: []string{firstCallback, secondCallback, lateCallback},
			panicking: map[string]bool{secondCallback: true},
			wantCalls: []string{
				firstCallback, secondCallback, lateCallback,
				firstCallback, secondCallback, lateCallback,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := newRecordingHandler()
			service := slog.New(handler)
			r := newRigLogger(t, service, flagruntime.Hooks{})
			log := &storedLog{}

			for _, name := range tt.order {
				record := log.record(name)

				r.holder.OnStore(func(run *flagruntime.Runtime) {
					record(run)

					if tt.panicking[name] {
						panic("the function of " + name)
					}
				})
			}

			r.start()

			first := r.feed(content(1, simpleObjs(t, 1)))
			assert.Equal(t, flagruntime.OutcomeApplied, first.Outcome)
			assert.Equal(t, uint64(1), first.Snapshot)
			assert.Equal(t, uint64(1), r.holder.Load().Status.Generation, "the status shows the new generation")
			assert.Equal(t, first, r.eng.Result(), "the engine finished the swap")

			second := r.feed(content(2, simpleObjs(t, 2)))
			assert.Equal(t, flagruntime.OutcomeApplied, second.Outcome)
			assert.Equal(t, uint64(2), second.Snapshot, "a later reload works")
			assert.Equal(t, uint64(2), r.holder.Load().Status.Generation)
			assert.Equal(t, second, r.eng.Result())

			calls, _ := log.snapshot()
			assert.Equal(t, tt.wantCalls, calls)

			handler.mu.Lock()
			lines := append([]string(nil), *handler.records...)
			handler.mu.Unlock()

			panics := 0

			for _, line := range lines {
				if strings.Contains(line, panicLog) {
					panics++

					assert.Contains(t, line, "panicType=string")
					assert.NotContains(t, line, "the function of")
					assert.Contains(t, line, "component=engine", "the line of the engine carries its component")
				}
			}

			assert.Equal(t, 2, panics, "each panic is logged once")

			// the service logger that the engine was given is not changed: its own lines carry no component
			service.Info("service line")

			handler.mu.Lock()
			last := (*handler.records)[len(*handler.records)-1]
			handler.mu.Unlock()

			assert.Equal(t, "service line", last)
		})
	}
}
