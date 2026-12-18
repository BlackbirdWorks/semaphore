package polling_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// BenchmarkSource_Poll_Unchanged is one pass over many flag set files and flag files that did not change since the
// last pass.
func BenchmarkSource_Poll_Unchanged(b *testing.B) {
	const sets = 40

	files := map[string]string{}

	for i := range sets {
		flagKey := fmt.Sprintf("flags/f%d.yaml", i)
		files[flagKey] = flagFile(i) + strings.Repeat("# padding of the flag file, one line\n", 300)
		files[fmt.Sprintf("%ss%d.yaml", setsPrefix, i)] = fmt.Sprintf(
			"apiKeys: [k%da, k%db, k%dc]\nflags:\n  - {key: %s}\n", i, i, i, flagKey,
		)
	}

	store := newMemStore(files)
	src, err := polling.New(&polling.Config{
		Backends:    map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
		Sources:     []polling.SourceSpec{sourceSpec()},
		Concurrency: 2,
	})
	require.NoError(b, err)

	run := func() {
		out := make(chan flagsource.Event, 4096)
		require.NoError(b, src.Poll(b.Context(), out))
		close(out)

		for range out {
		}
	}

	run()
	b.ReportAllocs()

	for b.Loop() {
		run()
	}
}
