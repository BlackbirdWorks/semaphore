package leakwait_test

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// Each row starts a goroutine whose frame is its own marker, so the parallel rows do not see each other.
type marker func(stop <-chan struct{}, started chan<- struct{})

func markerLeak(stop <-chan struct{}, started chan<- struct{}) {
	started <- struct{}{}

	<-stop
}

func markerLate(stop <-chan struct{}, started chan<- struct{}) {
	started <- struct{}{}

	<-stop
}

func markerFinish(stop <-chan struct{}, started chan<- struct{}) {
	started <- struct{}{}

	<-stop
}

func markerSeen(stop <-chan struct{}, started chan<- struct{}) {
	started <- struct{}{}

	<-stop
}

// run starts the marker goroutine (when there is one) and returns the function that ends it, which is safe to call
// again and is also run when the test ends.
func run(t *testing.T, goroutine marker) func() {
	t.Helper()

	stop := make(chan struct{})

	var once sync.Once

	end := func() { once.Do(func() { close(stop) }) }

	t.Cleanup(end)

	if goroutine != nil {
		started := make(chan struct{})

		go goroutine(stop, started)

		<-started
	}

	return end
}

func TestWait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		marker         marker
		name           string
		needle         string
		wantFrame      string
		bound          time.Duration
		wantLeft       int
		endOnFirstLook bool
	}{
		{
			name: "a leak is reported with its stack", marker: markerLeak, needle: "leakwait_test.markerLeak",
			bound: 50 * time.Millisecond, wantLeft: 1, wantFrame: "leakwait_test.markerLeak",
		},
		{
			name: "a goroutine that ends after the first look is waited for", marker: markerLate,
			needle: "leakwait_test.markerLate", bound: leakwait.Bound, endOnFirstLook: true, wantLeft: 0,
		},
		{
			name: "no match gives no stack", needle: noFrame, bound: time.Second, wantLeft: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			end := run(t, tt.marker)
			inner := leakwait.Contains(tt.needle)

			// the goroutine ends after the first look, as a client does that was closed a moment ago
			match := func(stack string) bool {
				found := inner(stack)
				if found && tt.endOnFirstLook {
					end()
				}

				return found
			}

			left := leakwait.Wait(tt.bound, match)

			require.Len(t, left, tt.wantLeft)

			for _, stack := range left {
				assert.Contains(t, stack, tt.wantFrame)
			}
		})
	}
}

func TestMatching(t *testing.T) {
	t.Parallel()

	tests := []struct {
		marker    marker
		name      string
		needle    string
		wantFrame string
		wantLeft  int
	}{
		{
			name: "a parked goroutine is returned with its stack", marker: markerSeen,
			needle: "leakwait_test.markerSeen", wantLeft: 1, wantFrame: "leakwait_test.markerSeen",
		},
		{name: "no match gives no stack", needle: noFrame, wantLeft: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run(t, tt.marker)

			left := leakwait.Matching(leakwait.Contains(tt.needle))

			require.Len(t, left, tt.wantLeft)

			for _, stack := range left {
				assert.Contains(t, stack, tt.wantFrame)
			}
		})
	}
}

const (
	stackA  = "a.b"
	noFrame = "no-such-frame-anywhere-xyz"
)

func TestContains(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		stack string
		parts []string
		want  bool
	}{
		{name: "one part found", stack: stackA + "\n\tfile.go:1", parts: []string{stackA}, want: true},
		{name: "any of the parts is enough", stack: stackA, parts: []string{"x", stackA}, want: true},
		{name: "no part found", stack: stackA, parts: []string{"x", "y"}, want: false},
		{name: "no parts match nothing", stack: stackA, parts: nil, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, leakwait.Contains(tt.parts...)(tt.stack))
		})
	}
}

func TestFinish(t *testing.T) {
	t.Parallel()

	tests := []struct {
		marker     marker
		name       string
		needle     string
		wantOutput string
		code       int
		wantCode   int
	}{
		{name: "nothing left keeps the code", needle: noFrame, code: 0, wantCode: 0},
		{name: "nothing left keeps a failing code", needle: noFrame, code: 2, wantCode: 2},
		{
			name: "a leak makes the code 1 and prints the stack", marker: markerFinish,
			needle: "leakwait_test.markerFinish", code: 0, wantCode: 1,
			wantOutput: "goroutine leak: the marker is still running after 50ms",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run(t, tt.marker)

			var out bytes.Buffer

			code := leakwait.Finish(&out, 50*time.Millisecond, tt.code, "the marker", leakwait.Contains(tt.needle))

			assert.Equal(t, tt.wantCode, code)

			if tt.wantOutput == "" {
				assert.Empty(t, out.String())

				return
			}

			assert.Contains(t, out.String(), tt.wantOutput)
			assert.Contains(t, out.String(), tt.needle)
		})
	}
}
