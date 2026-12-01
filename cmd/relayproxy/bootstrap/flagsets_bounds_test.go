package bootstrap_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const (
	pathPollInterval = "flagSets.pollInterval"
	boundsFile       = "version: 2\nconnections:\n  disk: {type: file, path: /srv/control}\n"
	boundsS3         = "version: 2\nconnections:\n  s3c: {type: s3, region: r, bucket: b}\n"
)

func boundsSets(settings string) string {
	return "flagSets:\n  sources: [{connection: disk}]\n" + settings
}

// What the bootstrap file accepts for the flag sets is what the change source accepts, at both boundaries, and what
// the store of the connection can read.
func TestFlagSetsBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
		// wantInterval and wantJitter are what an accepted file parses to (zero: not asserted).
		wantInterval time.Duration
		wantJitter   float64
	}{
		{
			name:         "interval of one second",
			doc:          boundsFile + boundsSets("  pollInterval: 1s\n"),
			wantInterval: time.Second, wantJitter: 0.1,
		},
		{
			name:    "interval below one second",
			doc:     boundsFile + boundsSets("  pollInterval: 999ms\n"),
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathPollInterval,
		},
		{
			name:         "jitter zero",
			doc:          boundsFile + boundsSets("  jitter: 0\n"),
			wantInterval: time.Minute, wantJitter: 0,
		},
		{
			name:         "jitter just below one",
			doc:          boundsFile + boundsSets("  jitter: 0.99\n"),
			wantInterval: time.Minute, wantJitter: 0.99,
		},
		{
			name:    "jitter one",
			doc:     boundsFile + boundsSets("  jitter: 1\n"),
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flagSets.jitter",
		},
		{
			name:    "jitter negative",
			doc:     boundsFile + boundsSets("  jitter: -0.1\n"),
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flagSets.jitter",
		},
		{
			name:    "no objects allowed",
			doc:     boundsFile + boundsSets("  maxObjects: 0\n"),
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flagSets.maxObjects",
		},
		{
			name:    "negative claim grace",
			doc:     boundsFile + boundsSets("  claimGrace: -1s\n"),
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "flagSets.claimGrace",
		},
		{
			name:    "claim grace zero: a duration is positive",
			doc:     boundsFile + boundsSets("  claimGrace: 0s\n"),
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "flagSets.claimGrace",
		},
		{
			name:    "start timeout zero: a duration is positive",
			doc:     boundsFile + boundsSets("  startTimeout: 0s\n"),
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "flagSets.startTimeout",
		},
		{
			name:         "start timeout of two minutes",
			doc:          boundsFile + boundsSets("  startTimeout: 2m\n"),
			wantInterval: time.Minute, wantJitter: 0.1,
		},
		{
			name: "a source prefix on a file connection",
			doc:  boundsFile + "flagSets:\n  sources: [{connection: disk, prefix: sets/prod/}]\n",
		},
		{
			name: "a source prefix on s3",
			doc:  boundsS3 + "flagSets:\n  sources: [{connection: s3c, prefix: sets/prod/}]\n",
		},
		{
			name:    "s3 connection without a region",
			doc:     "version: 2\nconnections:\n  s3c: {type: s3, bucket: b}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.s3c.region",
		},
		{
			name:    "s3 connection with a blank region",
			doc:     "version: 2\nconnections:\n  s3c: {type: s3, region: \" \", bucket: b}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.s3c.region",
		},
		{
			name:    "file connection with a blank path",
			doc:     "version: 2\nconnections:\n  disk: {type: file, path: \" \"}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.disk.path",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tcase.doc), nil, bootstrap.LoadOptions{})
			if tcase.wantErr == nil {
				require.NoError(t, err)

				if tcase.wantInterval != 0 {
					assert.Equal(t, tcase.wantInterval, time.Duration(*cfg.FlagSets.PollInterval))
					assert.InDelta(t, tcase.wantJitter, *cfg.FlagSets.Jitter, 0)
				}

				return
			}

			require.ErrorIs(t, err, tcase.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tcase.wantPath, perr.Path)
		})
	}
}

// A tool that reads only the destination skips the polling bounds, and nothing else.
func TestSkipRelayChecksLeavesOnlyThePollingBounds(t *testing.T) {
	t.Parallel()

	opts := bootstrap.LoadOptions{SkipRelayChecks: true}

	cfg, err := bootstrap.Parse(
		[]byte(boundsFile+boundsSets("  pollInterval: 500ms\n  jitter: 1\n")),
		nil,
		opts,
	)
	require.NoError(t, err)
	assert.Equal(t, 500*time.Millisecond, time.Duration(*cfg.FlagSets.PollInterval))
	assert.InDelta(t, 1.0, *cfg.FlagSets.Jitter, 0)

	_, err = bootstrap.Parse([]byte("version: 2\nconnections:\n  s3c: {type: s3, bucket: b}\n"), nil, opts)
	require.ErrorIs(t, err, bootstrap.ErrMissingValue)
}
