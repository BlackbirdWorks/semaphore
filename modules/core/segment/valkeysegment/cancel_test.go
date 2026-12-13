package valkeysegment_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// A lookup that the caller cancels returns at the cancel, with every pipelining mode, in a transaction and without:
// the server never answers and the call timeout is far away. A lookup that nobody cancels ends at the call timeout, as
// a timeout.
func TestProvider_Lookup_ReturnsAtTheCancel(t *testing.T) {
	t.Parallel()

	const (
		bound  = time.Second
		remote = 30 * time.Second
	)

	tests := []struct {
		name         string
		timeout      time.Duration
		wantClass    valkeysegment.Class
		wantErr      error
		cancel       bool
		withDeadline bool
	}{
		{name: "cancelled", timeout: remote, cancel: true, wantClass: valkeysegment.ClassCanceled, wantErr: context.Canceled},
		{
			name: "cancelled with a deadline of the caller", timeout: remote, cancel: true, withDeadline: true,
			wantClass: valkeysegment.ClassCanceled, wantErr: context.Canceled,
		},
		{
			name: "timeout, no cancel", timeout: 50 * time.Millisecond,
			wantClass: valkeysegment.ClassTimeout, wantErr: context.DeadlineExceeded,
		},
		{
			name: "timeout before the deadline of the caller", timeout: 50 * time.Millisecond, withDeadline: true,
			wantClass: valkeysegment.ClassTimeout, wantErr: context.DeadlineExceeded,
		},
	}

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAuto, valkeysegment.PipeliningAlways} {
		for _, atomic := range []bool{true, false} {
			for _, tt := range tests {
				name := string(mode) + "/" + tt.name
				if atomic {
					name += "/transaction"
				}

				t.Run(name, func(t *testing.T) {
					t.Parallel()

					srv := loaded(t)
					counters := &valkeysegment.Counters{}
					opts := atomicOptions(counters)
					opts.Atomic = &atomic
					opts.Pipelining = mode
					opts.Timeout = tt.timeout
					prov := newProvider(t, srv, opts)

					require.NoError(t, prov.Init(context.Background()))

					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()

					if tt.withDeadline {
						var stop context.CancelFunc

						ctx, stop = context.WithTimeout(ctx, remote)
						defer stop()
					}

					entered := srv.Hang()
					errs := make(chan error, 1)

					go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

					if tt.cancel {
						select {
						case <-entered:
							cancel()
						case err := <-errs:
							require.Fail(t, "the call ended before the server held it", "%v", err)
						case <-time.After(bound):
							require.Fail(t, "the server never held the call")
						}
					}

					select {
					case err := <-errs:
						var lookupErr *valkeysegment.LookupError

						require.ErrorAs(t, err, &lookupErr)
						assert.Equal(t, tt.wantClass, lookupErr.Class)
						require.ErrorIs(t, err, tt.wantErr)
					case <-time.After(bound):
						assert.Fail(t, "the lookup did not return", "within %s", bound)
					}
				})
			}
		}
	}
}
