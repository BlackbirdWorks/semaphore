//go:build bench

package filebatch_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
)

// BenchmarkWriter_Write is one file of 1,000 feature events, in each text format, into a new directory. It reports;
// it asserts nothing.
func BenchmarkWriter_Write(b *testing.B) {
	events := make([]exporter.ExportableEvent, 1000)
	for i := range events {
		events[i] = &exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: "anonymousUser", UserKey: "user-" + strconv.Itoa(i), CreationDate: 1617970547,
			Key: randomKey, Variation: "Default", Value: "YO", Source: sourceServer,
		}
	}

	for _, format := range []string{formatJSON, formatCSV} {
		b.Run(format, func(b *testing.B) {
			dir := b.TempDir()
			writer := &filebatch.Writer{Format: format, OutputDir: dir, Filename: "bench-{{ .Hostname}}"}

			b.ReportAllocs()

			for b.Loop() {
				_, err := writer.WriteIn(b.TempDir(), events)
				require.NoError(b, err)
			}
		})
	}
}
