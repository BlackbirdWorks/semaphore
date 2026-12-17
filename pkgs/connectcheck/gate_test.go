package connectcheck_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// gateWant is what a gated run ended with.
type gateWant struct {
	errs     []string
	warnings int
	attempts int32
}

func TestGate(t *testing.T) {
	t.Parallel()

	refused := connectcheck.Fail(connectcheck.ClassRefused)
	auth := connectcheck.Fail(connectcheck.ClassAuth)

	tests := map[string]struct {
		modes     map[string]connectcheck.Mode
		okAfter   int32 // the check passes from this try on, 0 for never
		failWith  error
		bound     time.Duration
		want      gateWant
		wantAfter bool
	}{
		"wait, store accepts after the third try": {
			modes: map[string]connectcheck.Mode{"store": connectcheck.ModeWait}, okAfter: 3, failWith: refused,
			bound: time.Minute, want: gateWant{attempts: 3},
		},
		"wait, store never reachable: one warning at the bound": {
			modes: map[string]connectcheck.Mode{"store": connectcheck.ModeWait}, failWith: refused,
			bound: time.Millisecond, want: gateWant{warnings: 1, attempts: -1},
		},
		"wait, permanent class ends the wait at once": {
			modes: map[string]connectcheck.Mode{"store": connectcheck.ModeWait}, failWith: auth,
			bound: time.Minute, want: gateWant{warnings: 1, attempts: 1},
		},
		"fail, never reachable: error of the start": {
			modes: map[string]connectcheck.Mode{"store": connectcheck.ModeFail}, failWith: refused,
			bound: time.Millisecond, want: gateWant{
				warnings: 1, attempts: -1,
				errs: []string{`connection "store" (valkey): the start-up check did not pass: ` +
					connectcheck.Cause(connectcheck.ClassTimeout)},
			},
		},
		"fail, permanent class: error of the start at once": {
			modes: map[string]connectcheck.Mode{"store": connectcheck.ModeFail}, failWith: auth,
			bound: time.Minute, want: gateWant{
				warnings: 1, attempts: 1,
				errs: []string{`connection "store" (valkey): the start-up check did not pass: ` +
					connectcheck.Cause(connectcheck.ClassAuth)},
			},
		},
		"fail, reachable: starts": {
			modes: map[string]connectcheck.Mode{"store": connectcheck.ModeFail}, okAfter: 1, failWith: refused,
			bound: time.Minute, want: gateWant{attempts: 1},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var tries atomic.Int32

			target := connectcheck.Target{
				Name: "store", Kind: kindValkey, RetryEvery: time.Nanosecond,
				Check: func(ctx context.Context) error {
					n := tries.Add(1)
					if tt.okAfter > 0 && n >= tt.okAfter {
						return nil
					}

					if tt.want.attempts == -1 {
						<-ctx.Done() // never answers: the bound ends the check
					}

					return tt.failWith
				},
			}
			gate, targets := connectcheck.NewGate([]connectcheck.Target{target}, tt.modes, tt.bound)

			assert.True(t, gate.Waiting(), "before the check ran")

			var (
				buf  syncBuffer
				mu   sync.Mutex
				errs []string
			)

			connectcheck.Run(logged(&buf), targets, func(res *connectcheck.Result) {
				err := gate.Record(res)
				if err != nil {
					mu.Lock()
					errs = append(errs, err.Error())
					mu.Unlock()
				}
			})

			got := gateWant{errs: errs, warnings: strings.Count(buf.String(), "connection check failed")}
			if tt.want.attempts != -1 {
				got.attempts = tries.Load()
			} else {
				got.attempts = -1
			}

			assert.Equal(t, tt.want, got)
			assert.False(t, gate.Waiting(), "after the check ended")
		})
	}
}

func TestGate_NotGated(t *testing.T) {
	t.Parallel()

	target := connectcheck.Target{Name: "other", Kind: kindValkey, Check: func(context.Context) error { return nil }}
	gate, targets := connectcheck.NewGate(
		[]connectcheck.Target{target}, map[string]connectcheck.Mode{"store": connectcheck.ModeFail}, time.Minute,
	)

	require.Len(t, targets, 1)
	assert.False(t, gate.Waiting())
	assert.Equal(t, time.Duration(0), targets[0].Bound)

	var nilGate *connectcheck.Gate

	assert.False(t, nilGate.Waiting())
}
