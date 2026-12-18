package usage_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// the names of the calls of the client that the tests tell apart.
const (
	apiFlagsFrom     = "FlagsFrom"
	apiFlagsBetween  = "FlagsBetween"
	apiSeriesBetween = "SeriesBetween"
	apiFlagsHourly   = "FlagsHourly"
	apiFlagsDaily    = "FlagsDaily"
	apiLastUsed      = "LastUsed"
	apiUnusedSince   = "UnusedSince"
	apiNeverUsed     = "NeverUsed"
	apiHorizon       = "Horizon"
)

// TestClient_RetentionSource_reads: how many times a call asks the source of the retentions (a store read). A call
// that cannot go on asks no one, a call with nothing selected makes no store call, and a call reads the note once.
func TestClient_RetentionSource_reads(t *testing.T) {
	t.Parallel()

	one := []usage.Flag{flag("a", "f")}

	selectors := func(flags []usage.Flag) []usage.Selector {
		out := make([]usage.Selector, len(flags))
		for i, f := range flags {
			out[i] = f
		}

		return out
	}

	calls := map[string]func(ctx context.Context, c *usage.Client, sel []usage.Flag) error{
		apiFlagsBetween: func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsBetween(ctx, at(15, 0, 0), at(16, 0, 0), selectors(sel)...)

			return failed(err)
		},
		apiFlagsFrom: func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsFrom(ctx, at(15, 0, 0), selectors(sel)...)

			return failed(err)
		},
		apiSeriesBetween: func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.SeriesBetween(ctx, at(15, 0, 0), at(16, 0, 0), usage.Hour, selectors(sel)...)

			return failed(err)
		},
		apiFlagsHourly: func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsHourly(ctx, selectors(sel)...)

			return failed(err)
		},
		apiFlagsDaily: func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsDaily(ctx, selectors(sel)...)

			return failed(err)
		},
		apiLastUsed: func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.LastUsed(ctx, selectors(sel)...)

			return failed(err)
		},
		apiNeverUsed: func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.NeverUsed(ctx, sel...)

			return failed(err)
		},
		apiUnusedSince: func(ctx context.Context, c *usage.Client, _ []usage.Flag) error {
			_, err := c.UnusedSince(ctx, usage.FlagSet{Name: "a"}, at(16, 0, 0), usage.Page{})

			return failed(err)
		},
		apiHorizon: func(ctx context.Context, c *usage.Client, _ []usage.Flag) error {
			_, err := c.Horizon(ctx)

			return failed(err)
		},
	}

	type row struct {
		wantErr   error
		name      string
		call      string
		sel       []usage.Flag
		wantReads int64
		cancelled bool
	}

	tests := make([]row, 0, len(calls)+12)

	for call := range calls {
		tests = append(tests, row{
			name: call + " with an ended context", call: call, sel: one, cancelled: true, wantErr: context.Canceled,
		})
	}

	for _, call := range []string{
		apiFlagsBetween, apiFlagsFrom, apiSeriesBetween, apiFlagsHourly, apiFlagsDaily, apiLastUsed, apiNeverUsed,
	} {
		tests = append(tests, row{name: call + " with nothing selected", call: call})
	}

	for _, call := range []string{apiFlagsBetween, apiLastUsed, apiNeverUsed, apiUnusedSince, apiHorizon} {
		tests = append(tests, row{name: call + " reads the note once", call: call, sel: one, wantReads: 1})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				source := &announced{} // no note: asked again by the next call
				fixture := newRig(usage.WithRetentionSource(source))

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				if tt.cancelled {
					cancel()
				}

				err := calls[tt.call](ctx, fixture.client, tt.sel)

				synctest.Wait() // a read that a call left running has ended

				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.NoError(t, err)
				}

				assert.Equal(t, tt.wantReads, source.reads.Load())
			})
		})
	}
}
