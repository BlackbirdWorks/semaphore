package bootstrap_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const (
	pathSourceConn = "flagSets.sources[0].connection"
	pathFlagsConn  = "flags.sources[0].connection"
	pathSourceKey  = "flagSets.sources[0].key"
)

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
			name: "a source on a connection of a kind that is no flag source",
			doc: control + "  web: {type: kinesis, region: us-east-1}\n" +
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
			wantPath: pathFlagsConn,
			wantLine: 6,
		},
		{
			name: "a source with no connection", doc: control + "flags:\n  sources:\n    - {key: a.yaml}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: pathFlagsConn, wantLine: 6,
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

// A googleStorage connection is a flag source, in flagSets.sources and in flags.sources, with the
// same request limit as an s3 connection; a connection of another kind is still refused, with the path of the setting.
func TestFlagSources_CloudConnections(t *testing.T) {
	t.Parallel()

	const (
		gcs   = "  g:\n    type: googleStorage\n    bucket: b\n    maxRequestsPerSecond: 7\n"
		sets  = "flagSets:\n  sources:\n    - {connection: g, prefix: flagsets/}\n"
		flags = "flags:\n  sources:\n    - {connection: g, prefix: flags/}\n"
		head  = "version: 2\nconnections:\n"
	)

	for name, doc := range map[string]string{
		"gcs flag sets": head + gcs + sets, "gcs flags": head + gcs + flags,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.InDelta(t, 7, cfg.Connections["g"].MaxRequestsPerSecond(), 0)
		})
	}

	runParseErrors(t, []parseErrorCase{
		{
			name: "a flag set source on a gcs connection with no bucket",
			doc:  head + "  g:\n    type: googleStorage\n" + sets, wantErr: bootstrap.ErrMissingValue,
			wantPath: pathBucket, wantLine: 3,
		},
		{
			name:     "a flag set source on a kinesis connection",
			doc:      head + "  g: {type: kinesis, region: us-east-1}\n" + sets,
			wantErr:  bootstrap.ErrWrongConnectionType,
			wantPath: pathSourceConn,
			wantLine: 6,
		},
		{
			name:     "a flags source on a kinesis connection",
			doc:      head + "  g: {type: kinesis, region: us-east-1}\n" + flags,
			wantErr:  bootstrap.ErrWrongConnectionType,
			wantPath: pathFlagsConn,
			wantLine: 6,
		},
	})
}

// An http connection is a flag source that names its flag set files by key (a server cannot be listed): a prefix, a
// missing key, a key that is no flag set file and a key on another kind are refused with the path of the setting.
func TestFlagSources_HTTPConnections(t *testing.T) {
	t.Parallel()

	const (
		web    = "  web: {type: http, url: 'https://example.com', maxRequestsPerSecond: 3}\n"
		bucket = "  s: {type: s3, region: us-east-1, bucket: b}\n"
		head   = "version: 2\nconnections:\n"
	)

	for name, doc := range map[string]string{
		"flag set files":  head + web + "flagSets:\n  sources:\n    - {connection: web, key: sets/a.yaml}\n",
		"flag files":      head + web + "flags:\n  sources:\n    - {connection: web, key: flags/a.yaml}\n",
		"toml flag files": head + web + "flags:\n  sources:\n    - {connection: web, key: flags/a.toml}\n",
		"next to a listed source": head + web + bucket +
			"flagSets:\n  sources:\n    - {connection: web, key: sets/a.json}\n" +
			"    - {connection: s, prefix: sets/}\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.InDelta(t, 3, cfg.Connections["web"].MaxRequestsPerSecond(), 0)
		})
	}

	runParseErrors(t, []parseErrorCase{
		{
			name:    "a prefix cannot be listed on an http connection",
			doc:     head + web + "flagSets:\n  sources:\n    - {connection: web, prefix: sets/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "flagSets.sources[0].prefix", wantLine: 6,
		},
		{
			name:    "no key on an http connection",
			doc:     head + web + "flagSets:\n  sources:\n    - {connection: web}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: pathSourceKey, wantLine: 6,
		},
		{
			name:    "a key that is no flag set file",
			doc:     head + web + "flagSets:\n  sources:\n    - {connection: web, key: sets/a.txt}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSourceKey, wantLine: 6,
		},
		{
			name:    "a key that leaves the base url",
			doc:     head + web + "flagSets:\n  sources:\n    - {connection: web, key: ../a.yaml}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSourceKey, wantLine: 6,
		},
		{
			name:    "a key on a connection that lists",
			doc:     head + bucket + "flagSets:\n  sources:\n    - {connection: s, key: sets/a.yaml}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: pathSourceKey, wantLine: 6,
		},
		{
			name:    "a flag file key that no extension tells the format of",
			doc:     head + web + "flags:\n  sources:\n    - {connection: web, key: flags/current}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flags.sources[0].key", wantLine: 6,
		},
		{
			name:    "a segments file in toml",
			doc:     head + web + "flags:\n  segments:\n    - {connection: web, key: segments/a.toml}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flags.segments[0].key", wantLine: 6,
		},
		{
			name:    "a prefix in the flags section on an http connection",
			doc:     head + web + "flags:\n  sources:\n    - {connection: web, prefix: flags/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "flags.sources[0].prefix", wantLine: 6,
		},
	})
}
