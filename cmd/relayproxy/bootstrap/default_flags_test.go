package bootstrap_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const (
	pathFirstSource = "flags.sources[0]"
	nameUnknownKey  = "an unknown key"
	nameNeither     = "neither"
	connControl     = "control"
)

const plainDoc = control + "flags:\n  sources:\n    - {connection: " + connControl + ", prefix: flags/}\n"

func TestFlags_Errors(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name: "no source", doc: control + "flags:\n  sources: []\n", wantErr: bootstrap.ErrMissingValue,
			wantPath: "flags.sources", wantLine: 5,
		},
		{
			name:     "a source on a connection that is not there",
			doc:      control + "flags:\n  sources:\n    - {connection: nope, key: a.yaml}\n",
			wantErr:  bootstrap.ErrDanglingReference,
			wantPath: "flags.sources[0].connection",
			wantLine: 6,
		},
		{
			name: "a source with no connection", doc: control + "flags:\n  sources:\n    - {key: a.yaml}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "flags.sources[0].connection", wantLine: 6,
		},
		{
			name:     "a source with a key and a prefix",
			doc:      control + "flags:\n  sources:\n    - {connection: " + connControl + ", key: a.yaml, prefix: b/}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathFirstSource,
			wantLine: 6,
		},
		{
			name:     "a source with neither",
			doc:      control + "flags:\n  sources:\n    - {connection: " + connControl + "}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathFirstSource,
			wantLine: 6,
		},
		{
			name:     "a key that leaves the connection",
			doc:      control + "flags:\n  sources:\n    - {connection: " + connControl + ", key: ../a.yaml}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathFirstSource,
			wantLine: 6,
		},
		{
			name: "a segments entry on a connection that is not there",
			doc: control + "flags:\n  sources:\n    - {connection: " + connControl + ", prefix: flags/}\n" +
				"  segments:\n    - {connection: nope, key: s.yaml}\n",
			wantErr: bootstrap.ErrDanglingReference, wantPath: "flags.segments[0].connection", wantLine: 8,
		},
		{
			name: "an API key twice", doc: plainDoc + "  apiKeys: [one, one]\n", wantErr: bootstrap.ErrDuplicateKey,
			wantPath: "flags.apiKeys[1]", wantLine: 7,
		},
		{
			name: "an empty API key", doc: plainDoc + "  apiKeys: [\"\"]\n", wantErr: bootstrap.ErrInvalidValue,
			wantPath: "flags.apiKeys[0]", wantLine: 7,
		},
		{
			name: nameUnknownKey, doc: plainDoc + "  name: other\n", wantErr: bootstrap.ErrUnknownKey,
			wantPath: "flags.name", wantLine: 7,
		},
	})
}

// A file needs flagSets.sources or flags.sources, and both together are allowed. The loader the relay and `config
// validate` use says the same when neither is there.
func TestFlags_Forms(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		name         string
		doc          string
		wantFlagSets int
		wantFlags    bool
	}{
		{name: nameNeither, doc: control, wantErr: bootstrap.ErrNoFlagSets},
		{name: "an empty flagSets section", doc: control + "flagSets: {}\n", wantErr: bootstrap.ErrMissingValue},
		{name: "only flags", doc: plainDoc, wantFlags: true},
		{name: "only flag set files", doc: directDoc, wantFlagSets: 1},
		{
			name:         "both",
			doc:          directDoc + "flags:\n  sources:\n    - {connection: " + connControl + ", key: shared.yaml}\n",
			wantFlags:    true,
			wantFlagSets: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := fileMap{"/etc/semaphore.yaml": tt.doc}
			opts := options(nil, files, false)

			cfg, err := bootstrap.Load(&bootstrap.Overrides{Config: "/etc/semaphore.yaml"}, opts)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantFlags, cfg.Flags != nil)
			assert.True(t, cfg.HasFlagSources())
			require.NotNil(t, cfg.FlagSets, "the settings of the polling have their defaults with or without sources")
			assert.Len(t, cfg.FlagSets.Sources, tt.wantFlagSets)
			assert.Equal(t, time.Minute, time.Duration(*cfg.FlagSets.PollInterval))
		})
	}
}

func TestFlags_Valid(t *testing.T) {
	t.Parallel()

	doc := control + "flags:\n  sources:\n    - {connection: " + connControl + ", prefix: flags/}\n" +
		"    - {connection: " + connControl + ", key: shared/flags.yaml}\n" +
		"  segments:\n    - {connection: " + connControl + ", key: segments/eu.yaml}\n  apiKeys: [key-1, key-2]\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
	require.NoError(t, err)

	assert.Equal(t, []bootstrap.FlagEntry{
		{Connection: connControl, Prefix: "flags/"}, {Connection: connControl, Key: "shared/flags.yaml"},
	}, cfg.Flags.Sources)
	assert.Equal(t, []bootstrap.FlagEntry{{Connection: connControl, Key: "segments/eu.yaml"}}, cfg.Flags.Segments)
	assert.Equal(t, []string{"key-1", "key-2"}, cfg.Flags.APIKeys)
}
