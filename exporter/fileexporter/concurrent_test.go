package fileexporter_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/fileexporter"
)

// Concurrent exports of one exporter share its writer: under -race the settings must not be written outside the lock
// of the writer, and the Format field of the exporter stays what the operator set.
func TestExporter_Export_Concurrent(t *testing.T) {
	t.Parallel()

	exp := &fileexporter.Exporter{OutputDir: t.TempDir(), Format: "JSON"}

	var wg sync.WaitGroup

	for range 8 {
		wg.Go(func() {
			err := exp.Export(t.Context(), []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind: "feature", ContextKind: "anonymousUser", UserKey: "u", CreationDate: 1, Key: "f",
					Variation: "v", Value: true, Default: false, Version: "", Source: "", Metadata: nil,
				},
			})
			assert.NoError(t, err)
		})
	}

	wg.Wait()

	assert.Equal(t, "JSON", exp.Format, "an export does not rewrite the settings of the exporter")
}
