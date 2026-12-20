package bootstrap_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// The start timeout is one top-level key with a default of one minute; zero and negative are refused, and the old key
// under flagSets is refused with the new key named.
func TestConfig_StartTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		doc         string
		wantErr     error
		wantPath    string
		wantMessage string
		want        time.Duration
	}{
		{name: "absent: one minute", doc: boundsFile + boundsSets(""), want: time.Minute},
		{name: "two minutes", doc: boundsFile + "startTimeout: 2m\n" + boundsSets(""), want: 2 * time.Minute},
		{
			name: "zero", doc: boundsFile + "startTimeout: 0s\n" + boundsSets(""),
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "startTimeout",
		},
		{
			name: "negative", doc: boundsFile + "startTimeout: -5s\n" + boundsSets(""),
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "startTimeout",
		},
		{
			name:        "the old key under flagSets",
			doc:         boundsFile + boundsSets("  startTimeout: 30s\n"),
			wantErr:     bootstrap.ErrUnknownKey,
			wantPath:    "flagSets.startTimeout",
			wantMessage: `top-level key "startTimeout"`,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tcase.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			if tcase.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, tcase.want, time.Duration(*cfg.StartTimeout))

				return
			}

			require.ErrorIs(t, err, tcase.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tcase.wantPath, perr.Path)
			assert.Contains(t, err.Error(), tcase.wantMessage)
		})
	}
}
