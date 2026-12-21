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

// storeName is the connection of the rows.
const storeName = "store"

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
		failWith  error
		modes     map[string]bool
		want      *gateWant
		bound     time.Duration
		okAfter   int32 // the check passes from this try on, 0 for never
		wantAfter bool
	}{
		"wait, store accepts after the third try": {
			modes: map[string]bool{storeName: true}, okAfter: 3, failWith: refused,
			bound: time.Minute, want: &gateWant{attempts: 3},
		},
		"wait, never reachable: error of the start": {
			modes: map[string]bool{storeName: true}, failWith: refused,
			bound: time.Millisecond, want: &gateWant{
				warnings: 1,
				attempts: -1,
				errs: []string{
					`connection "store" (valkey at db:6379) did not connect, error=timeout: the start-up check did not pass: ` +
						connectcheck.Cause(
							connectcheck.ClassTimeout,
						),
				},
			},
		},
		"wait, permanent class: error of the start at once": {
			modes: map[string]bool{storeName: true}, failWith: auth,
			bound: time.Minute, want: &gateWant{
				warnings: 1,
				attempts: 1,
				errs: []string{
					`connection "store" (valkey at db:6379) did not connect, error=auth: the start-up check did not pass: ` +
						connectcheck.Cause(
							connectcheck.ClassAuth,
						),
				},
			},
		},
		"wait, reachable: starts": {
			modes: map[string]bool{storeName: true}, okAfter: 1, failWith: refused,
			bound: time.Minute, want: &gateWant{attempts: 1},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var tries atomic.Int32

			target := connectcheck.Target{
				Name: storeName, Kind: kindValkey, Endpoint: "db:6379", RetryEvery: time.Nanosecond,
				Check: func(ctx context.Context) error {
					n := tries.Add(1)
					if tt.okAfter > 0 && n >= tt.okAfter {
						return nil
					}

					if tt.want.attempts == -1 {
						<-ctx.Done() // never answers: the bound ends the check, and it is the only failure there is

						return ctx.Err()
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
				if err == nil {
					return
				}

				mu.Lock()
				defer mu.Unlock()

				errs = append(errs, err.Error())
			})

			got := gateWant{errs: errs, warnings: strings.Count(buf.String(), "connection check failed")}
			if tt.want.attempts != -1 {
				got.attempts = tries.Load()
			} else {
				got.attempts = -1
			}

			assert.Equal(t, *tt.want, got)
			// a failed check keeps the gate closed: the start fails, and the probes never answer 200 meanwhile
			assert.Equal(t, len(errs) > 0, gate.Waiting(), "after the check ended")
		})
	}
}

func TestGate_NotGated(t *testing.T) {
	t.Parallel()

	target := connectcheck.Target{Name: "other", Kind: kindValkey, Check: func(context.Context) error { return nil }}
	gate, targets := connectcheck.NewGate(
		[]connectcheck.Target{target}, map[string]bool{storeName: true}, time.Minute,
	)

	require.Len(t, targets, 1)
	assert.False(t, gate.Waiting())
	assert.Equal(t, time.Duration(0), targets[0].Bound)

	var nilGate *connectcheck.Gate

	assert.False(t, nilGate.Waiting())
}
