package relaycore_test

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFlagSourceMetrics_InvalidFilesUncapped(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const total = 25

		dir := t.TempDir()
		put := filePut(t, dir)

		for i := range total {
			key := fmt.Sprintf("flagsets/bad-%02d.yaml", i)
			put(key, []byte("name: bad\napiKeys: [\"\"]\nflags:\n  - {key: flags/a.yaml}\n"))
		}

		opts := secretOptions(nil)
		doc := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
			quietTail("    - {connection: src, prefix: flagsets/}\n", "")

		deps, harness := newBubbleDeps(t, opts)
		reg := prometheus.NewRegistry()
		deps.Registerer = reg

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		status := harness.core.Status().FlagSources.Data
		assert.Len(t, status.Invalid, 20)
		assert.Equal(t, total, status.InvalidCount)

		want := fmt.Sprintf(
			"# HELP semaphore_flagsource_invalid_files "+
				"Flag set files that cannot be served as they are now; the files and reasons are in /info.\n"+
				"# TYPE semaphore_flagsource_invalid_files gauge\n"+
				"semaphore_flagsource_invalid_files %d\n",
			total,
		)
		require.NoError(
			t,
			testutil.GatherAndCompare(reg, strings.NewReader(want), "semaphore_flagsource_invalid_files"),
		)
	})
}
