package bootstrap_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const pathSourceConn = "flagSets.sources[0].connection"

const directDoc = control + "flagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n"

func TestFlagSets_Errors(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name:    "no source",
			doc:     control + "flagSets:\n  sources: []\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "flagSets.sources", wantLine: 5,
		},
		{
			name:    "a source names a connection that is not there",
			doc:     control + "flagSets:\n  sources:\n    - {connection: nope}\n",
			wantErr: bootstrap.ErrDanglingReference, wantPath: pathSourceConn, wantLine: 6,
		},
		{
			name: "a source on a connection of a kind that cannot list",
			doc: control + "  web: {type: http, url: 'https://example.com'}\n" +
				"flagSets:\n  sources:\n    - {connection: web}\n",
			wantErr: bootstrap.ErrWrongConnectionType, wantPath: pathSourceConn, wantLine: 7,
		},
		{
			name: "a source on a connection with no bucket",
			doc: "version: 2\nconnections:\n  control: {type: s3, region: us-east-1}\n" +
				"flagSets:\n  sources:\n    - {connection: control}\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathSourceConn,
			wantLine: 6,
		},
		{
			name:    "a prefix that starts with a slash",
			doc:     control + "flagSets:\n  sources:\n    - {connection: control, prefix: /flagsets/}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flagSets.sources[0].prefix", wantLine: 6,
		},
		{
			name:    "the same source twice",
			doc:     control + "flagSets:\n  sources:\n    - {connection: control}\n    - {connection: control}\n",
			wantErr: bootstrap.ErrDuplicateKey, wantPath: "flagSets.sources[1]", wantLine: 7,
		},
		{
			name:    "an unknown key of a source",
			doc:     control + "flagSets:\n  sources:\n    - {connection: control, path: x}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "flagSets.sources[0].path", wantLine: 6,
		},
		{
			name:    "a poll interval that is too short",
			doc:     control + "flagSets:\n  pollInterval: 10ms\n  sources: [{connection: control}]\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flagSets.pollInterval", wantLine: 5,
		},
		{
			name:    "a jitter that is too large",
			doc:     control + "flagSets:\n  jitter: 1\n  sources: [{connection: control}]\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathFlagSetsJitter, wantLine: 5,
		},
	})
}

func TestFlagSets_Valid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		doc          string
		wantState    string
		wantInterval time.Duration
		wantSources  int
	}{
		{name: "the defaults", doc: directDoc, wantInterval: time.Minute, wantSources: 1},
		{
			name:         "a cache directory and a poll interval",
			wantInterval: time.Minute,
			wantState:    "/var/lib/semaphore",
			doc:          directDoc + "controlPlane:\n  cacheDir: /var/lib/semaphore\n",
			wantSources:  1,
		},
		{
			name:         "two sources on two connections",
			wantInterval: time.Minute,
			wantSources:  2,
			doc: control + "  other: {type: file, path: /tmp}\nflagSets:\n  sources:\n" +
				"    - {connection: control}\n    - {connection: other, prefix: flagsets}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			require.NotNil(t, cfg.FlagSets)

			assert.Len(t, cfg.FlagSets.Sources, tt.wantSources)
			assert.Equal(t, tt.wantInterval, time.Duration(*cfg.FlagSets.PollInterval))

			if tt.wantState != "" {
				require.NotNil(t, cfg.ControlPlane)
				assert.Equal(t, tt.wantState, cfg.ControlPlane.CacheDir)
			}
		})
	}
}
