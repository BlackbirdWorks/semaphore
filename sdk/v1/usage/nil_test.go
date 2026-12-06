package usage_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// TestClient_Unusable: a client without a store, without a Valkey client, with a bad prefix, or a zero client never
// panics: every call returns the programming error, which is not an ErrStore (a retry cannot cure it).
func TestClient_Unusable(t *testing.T) {
	t.Parallel()

	env := exampleClient()
	t.Cleanup(env.done)

	var nilClient *usage.Client

	tests := []struct {
		client  *usage.Client
		wantErr error
		name    string
	}{
		{client: usage.New(nil), wantErr: usage.ErrNilStore, name: "New(nil)"},
		{client: usage.NewValkey(nil), wantErr: usage.ErrNilClient, name: "NewValkey(nil)"},
		{
			client: usage.NewValkey(env.client, usage.WithKeyPrefix("a{b")), wantErr: usage.ErrBadPrefix,
			name: "bad prefix",
		},
		{client: &usage.Client{}, wantErr: usage.ErrNilStore, name: "zero client"},
		{client: nilClient, wantErr: usage.ErrNilStore, name: "nil client"},
	}

	calls := map[string]func(ctx context.Context, c *usage.Client) error{
		"FlagsFrom": func(ctx context.Context, c *usage.Client) error {
			_, err := c.FlagsFrom(ctx, at(nowDay-1, 0, 0), flag("s", "f"))

			return failed(err)
		},
		"FlagsBetween": func(ctx context.Context, c *usage.Client) error {
			_, err := c.FlagsBetween(ctx, at(nowDay-1, 0, 0), at(nowDay, 0, 0))

			return failed(err)
		},
		"SeriesBetween": func(ctx context.Context, c *usage.Client) error {
			_, err := c.SeriesBetween(ctx, at(nowDay-1, 0, 0), at(nowDay, 0, 0), usage.Hour, flag("s", "f"))

			return failed(err)
		},
		"FlagsHourly": func(ctx context.Context, c *usage.Client) error {
			_, err := c.FlagsHourly(ctx, flag("s", "f"))

			return failed(err)
		},
		"FlagsDaily": func(ctx context.Context, c *usage.Client) error {
			_, err := c.FlagsDaily(ctx, flag("s", "f"))

			return failed(err)
		},
		"LastUsed": func(ctx context.Context, c *usage.Client) error {
			_, err := c.LastUsed(ctx, flag("s", "f"))

			return failed(err)
		},
		"UnusedSince": func(ctx context.Context, c *usage.Client) error {
			_, err := c.UnusedSince(ctx, usage.FlagSet{Name: "s"}, at(nowDay, 0, 0), usage.Page{})

			return failed(err)
		},
		"NeverUsed": func(ctx context.Context, c *usage.Client) error {
			_, err := c.NeverUsed(ctx, flag("s", "f"))

			return failed(err)
		},
		"Horizon": func(ctx context.Context, c *usage.Client) error {
			_, err := c.Horizon(ctx)

			return failed(err)
		},
	}

	for _, tt := range tests {
		for callName, call := range calls {
			t.Run(tt.name+"/"+callName, func(t *testing.T) {
				t.Parallel()

				err := call(t.Context(), tt.client)
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotErrorIs(t, err, usage.ErrStore)
			})
		}
	}
}

// TestClient_NilOptions: a nil option is skipped, not called.
func TestClient_NilOptions(t *testing.T) {
	t.Parallel()

	env := exampleClient()
	t.Cleanup(env.done)

	var nilOption usage.Option

	plain := usage.New(usagetest.NewStore(), nilOption, usage.WithClock(now), nil)
	_, err := plain.FlagsFrom(t.Context(), at(nowDay-1, 0, 0), flag("s", "f"))
	require.NoError(t, err)

	remote := usage.NewValkey(env.client, nil, nilOption, usage.WithClock(now))
	_, err = remote.FlagsFrom(t.Context(), at(nowDay-1, 0, 0), flag("s", "f"))
	require.NoError(t, err)
}

// ReplyCode is the function of package store, reachable from package usage.
func TestReplyCode(t *testing.T) {
	t.Parallel()

	code, ok := usage.ReplyCode(fmt.Errorf("read: %w", store.Replied("NOPERM")))
	assert.True(t, ok)
	assert.Equal(t, "NOPERM", code)

	_, ok = usage.ReplyCode(usage.ErrReplied)
	assert.False(t, ok)
}
