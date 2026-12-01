package relaycore_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
)

// A connection with maxRequestsPerSecond is behind one limit, and the status shows it with the requests it refused.
func TestCore_RequestLimitsOfTheConnections(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		connection string
		want       []relaycore.RequestLimitStatus
	}{
		{
			name:       "no limit, no limiter",
			connection: "{type: file, path: \"%s\"}",
			want:       []relaycore.RequestLimitStatus{},
		},
		{
			name: "a limit", connection: "{type: file, path: \"%s\", maxRequestsPerSecond: 4}",
			want: []relaycore.RequestLimitStatus{{Connection: connName, MaxPerSecond: 4}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			opts := secretOptions(map[string]string{hookEnv: deadURL})
			doc := "version: 2\nconnections:\n  " + connName + ": " + fmt.Sprintf(tt.connection, dir) + "\n" +
				controlDoc(connName, "")

			core, err := relaycore.New(t.Context(), parse(t, doc, opts), &relaycore.Deps{Secrets: opts})
			require.NoError(t, err)

			t.Cleanup(func() { require.NoError(t, core.Shutdown(t.Context())) })

			assert.Equal(t, tt.want, core.Status().RequestLimits)
		})
	}
}

// A core that does not run looks at nothing: a refresh says so, and shutting it down twice gives the same answer.
func TestCore_RefreshBeforeRunAndShutdownTwice(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{hookEnv: deadURL})

	core, err := relaycore.New(t.Context(), parse(t, fileDoc(t.TempDir(), ""), opts), &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)

	_, err = core.Refresh(t.Context())
	require.ErrorIs(t, err, service.ErrNotPolling)

	require.NoError(t, core.Shutdown(t.Context()))
	require.NoError(t, core.Shutdown(t.Context()), "a later call waits for the first and gives its result")
}

// The settings of the flag sets that the file leaves out take the defaults of the flag data.
func TestNewWithFlagSetsSettingsLeftOut(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{hookEnv: deadURL})
	cfg := parse(t, fileDoc(t.TempDir(), ""), opts)
	cfg.FlagSets.MaxObjects, cfg.FlagSets.ClaimGrace = nil, nil
	cfg.FlagSets.PollInterval, cfg.FlagSets.Jitter = nil, nil

	core, err := relaycore.New(t.Context(), cfg, &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)
	require.NoError(t, core.Shutdown(t.Context()))
}

// An event accelerator on an s3 source builds a core: the accelerator is part of its status. No request is made
// before the core runs.
func TestNewWithAnEventAccelerator(t *testing.T) {
	t.Parallel()

	env := map[string]string{"AK": canaryKey, "SK": canarySecret, hookEnv: deadURL}
	opts := secretOptions(env)
	doc := "version: 2\nconnections:\n  s3c:\n    type: s3\n    region: us-east-1\n    bucket: b\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n      secretAccessKey: {fromEnv: SK}\n" +
		"  queue: {type: sqs, region: us-east-1, queueUrl: \"http://127.0.0.1:1/1/q\"}\n" +
		"flagSets:\n  sources: [{connection: s3c, prefix: sets/}]\n  jitter: 0\n  eventAccelerator: {connection: queue}\n" +
		"flags:\n  apiKeys: [open-key]\n  sources: [{connection: s3c, prefix: flags/}]\n"

	core, err := relaycore.New(t.Context(), parse(t, doc, opts), &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, core.Shutdown(t.Context())) })

	status := core.Status()
	require.NotNil(t, status.Accelerator)
}
