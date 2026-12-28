package relaycore_test

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// A Valkey connection that only a usage exporter uses passes the check of the exporter, and nothing else is reported
// for it: no warning, and no failed check in the summary.
func TestCore_ConnectionChecksOfAnExporterOnlyConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		startup     string
		wantSummary string
		wantFailed  bool
	}{
		{name: "usage exporter and no segments", wantSummary: "passed=1 failed=0 skipped=1"},
		{
			name: "the same with startup skip written out", startup: ", startup: skip",
			wantSummary: "passed=2 failed=0 skipped=0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "flagsets"), 0o750))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "flagsets", "one.yaml"), []byte(setFileOne), 0o600))
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "flags"), 0o750))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "flags", "a.yaml"), flagsYAML(1), 0o600))

			usage := valkeyfake.Start(t, func() time.Time { return time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC) })
			doc := "version: 2\nconnections:\n  src: {type: file, path: \"" + dir + "\"}\n" +
				"  usagestore: {type: valkey, addresses: [\"" + usage.Addr() + "\"], forceSingleClient: true" + tt.startup + "}\n" +
				quietTail("    - {connection: src, prefix: flagsets/}\n", "") +
				"  usage: {kind: valkey, connection: usagestore, eventType: usage, flushInterval: 1h}\n"

			opts := secretOptions(nil)
			deps, harness := newDeps(t, opts)
			deps.NoConnectionChecks = false

			logs := &syncBuffer{}
			deps.Logger = slog.New(slog.NewTextHandler(logs, nil))

			harness.start(t, parse(t, doc, opts), deps)

			require.Eventually(t, func() bool {
				return strings.Contains(logs.String(), "connections checked")
			}, waitBound, time.Millisecond)

			assert.Contains(t, logs.String(), tt.wantSummary, logs.String())
			assert.Equal(t, tt.wantFailed, strings.Contains(logs.String(), "connection check failed"), logs.String())
		})
	}
}
