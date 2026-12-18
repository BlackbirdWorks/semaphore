package connectcheck_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

const (
	opConnect = "connect"
	opRead    = "read"
)

const (
	netTCP      = "tcp"
	typeOpError = "error type *net.OpError"
)

// A [net.OpError] may carry no cause: it is no TLS alert, and reading it must not panic.
func TestClassify_OpErrorWithoutCause(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		err       error
		wantClass connectcheck.Class
	}{
		"no cause": {err: &net.OpError{Op: opConnect, Net: netTCP}, wantClass: connectcheck.ClassOther},
		"wrapped, no cause": {
			err:       errors.Join(errClosing, &net.OpError{Op: opRead}),
			wantClass: connectcheck.ClassOther,
		},
		"a peer alert": {
			err:       &net.OpError{Op: "remote error", Err: testError("remote error: tls: bad certificate")},
			wantClass: connectcheck.ClassTLS,
		},
		"another cause": {
			err:       &net.OpError{Op: opConnect, Err: testError("boom")},
			wantClass: connectcheck.ClassOther,
		},
		"a nil error": {err: nil, wantClass: connectcheck.ClassOther},
		"a refused dial": {
			err:       &net.OpError{Op: opConnect, Err: syscall.ECONNREFUSED},
			wantClass: connectcheck.ClassRefused,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.NotPanics(t, func() {
				assert.Equal(t, tt.wantClass, connectcheck.Classify(tt.err))
			})
		})
	}
}

// Describe reads the text of the error: an [net.OpError] without a cause panics there in the standard library, and
// the description says the type of the error instead.
func TestDescribe_OpErrorWithoutCause(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		err  error
		want string
	}{
		"no cause": {err: &net.OpError{Op: opConnect, Net: netTCP}, want: typeOpError},
		"wrapped, no cause": {
			err:  fmt.Errorf("dial: %w", &net.OpError{Op: opRead}),
			want: typeOpError,
		},
		"wrapped twice, no cause": {
			err:  fmt.Errorf("check: %w", fmt.Errorf("dial: %w", &net.OpError{Op: opRead, Net: netTCP})),
			want: typeOpError,
		},
		"joined, no cause": {
			err:  errors.Join(errClosing, &net.OpError{Op: opRead}),
			want: "error type *errors.joinError",
		},
		"a cause": {
			err:  &net.OpError{Op: opConnect, Err: testError("boom")},
			want: "error type connectcheck_test.testError",
		},
		"a reply": {err: testError("ERR unknown command"), want: "reply ERR"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.NotPanics(t, func() {
				assert.Equal(t, tt.want, connectcheck.Describe(tt.err))
			})
		})
	}
}

// Target.Last is read once when the bound ends: a Last that clears between two reads must not turn a failed check
// into a passed one.
func TestRunReadsLastOnce(t *testing.T) {
	t.Parallel()

	var (
		calls atomic.Int32
		got   []*connectcheck.Result
	)

	connectcheck.Run(logged(&syncBuffer{}), []connectcheck.Target{{
		Name: "c", Kind: kindValkey, Endpoint: endpoint, Bound: 20 * time.Millisecond,
		Last: func() error {
			if calls.Add(1) == 1 {
				return connectcheck.FailBecause(connectcheck.ClassOther, errClosing)
			}

			return nil
		},
		Check: func(ctx context.Context) error {
			<-ctx.Done()

			return ctx.Err()
		},
	}}, func(r *connectcheck.Result) { got = append(got, r) })

	require.Len(t, got, 1)
	assert.Equal(t, connectcheck.ResultFailed, got[0].Result)
	assert.Equal(t, connectcheck.ClassOther, got[0].Class)
	assert.Equal(t, int32(1), calls.Load(), "Last is read once")
}

// A target that Start marked is settled when ctx ends the check too, with no line written.
func TestRunSettlesWhenCancelled(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		cancelBefore bool
	}{
		"cancelled while the check runs": {},
		"cancelled before the run":       {cancelBefore: true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			buf := &syncBuffer{}
			ctx, cancel := context.WithCancel(logged(buf))

			var started, settled atomic.Int32

			targets := []connectcheck.Target{{
				Name: "c", Kind: kindValkey, Bound: time.Hour,
				Started: func() { started.Add(1) },
				Settled: func() { settled.Add(1) },
				Check: func(ctx context.Context) error {
					cancel()
					<-ctx.Done()

					return ctx.Err()
				},
			}}

			connectcheck.Start(targets)

			if tt.cancelBefore {
				cancel()
			}

			connectcheck.Run(ctx, targets, nil)

			assert.Equal(t, int32(1), started.Load())
			assert.Equal(t, int32(1), settled.Load())
			assert.NotContains(t, buf.String(), "connection check")
		})
	}
}
