package usage_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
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
		"FlagsBetween": func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsBetween(ctx, at(15, 0, 0), at(16, 0, 0), selectors(sel)...)

			return failed(err)
		},
		"FlagsFrom": func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsFrom(ctx, at(15, 0, 0), selectors(sel)...)

			return failed(err)
		},
		"SeriesBetween": func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.SeriesBetween(ctx, at(15, 0, 0), at(16, 0, 0), usage.Hour, selectors(sel)...)

			return failed(err)
		},
		"FlagsHourly": func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsHourly(ctx, selectors(sel)...)

			return failed(err)
		},
		"FlagsDaily": func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.FlagsDaily(ctx, selectors(sel)...)

			return failed(err)
		},
		"LastUsed": func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.LastUsed(ctx, selectors(sel)...)

			return failed(err)
		},
		"NeverUsed": func(ctx context.Context, c *usage.Client, sel []usage.Flag) error {
			_, err := c.NeverUsed(ctx, sel...)

			return failed(err)
		},
		"UnusedSince": func(ctx context.Context, c *usage.Client, _ []usage.Flag) error {
			_, err := c.UnusedSince(ctx, usage.FlagSet{Name: "a"}, at(16, 0, 0), usage.Page{})

			return failed(err)
		},
		"Horizon": func(ctx context.Context, c *usage.Client, _ []usage.Flag) error {
			_, err := c.Horizon(ctx)

			return failed(err)
		},
	}

	type row struct {
		name      string
		call      string
		sel       []usage.Flag
		cancelled bool
		wantReads int64
		wantErr   error
	}

	var tests []row

	for call := range calls {
		tests = append(tests, row{
			name: call + " with an ended context", call: call, sel: one, cancelled: true, wantErr: context.Canceled,
		})
	}

	for _, call := range []string{
		"FlagsBetween", "FlagsFrom", "SeriesBetween", "FlagsHourly", "FlagsDaily", "LastUsed", "NeverUsed",
	} {
		tests = append(tests, row{name: call + " with nothing selected", call: call})
	}

	for _, call := range []string{"FlagsBetween", "LastUsed", "NeverUsed", "UnusedSince", "Horizon"} {
		tests = append(tests, row{name: call + " reads the note once", call: call, sel: one, wantReads: 1})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				source := &announced{} // no note: asked again by the next call
				rig := newRig(usage.WithRetentionSource(source))

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				if tt.cancelled {
					cancel()
				}

				err := calls[tt.call](ctx, rig.client, tt.sel)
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
