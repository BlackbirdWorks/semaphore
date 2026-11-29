package fileexporter_test

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/fileexporter"
)

// flushEvents returns the events of one flush: n events whose user keys are "flush<flush>-user<i>".
func flushEvents(flush, n int) ([]exporter.ExportableEvent, []string) {
	events := make([]exporter.ExportableEvent, 0, n)
	want := make([]string, 0, n)

	for i := range n {
		event := &exporter.FeatureEvent{
			Kind:         "feature",
			ContextKind:  "user",
			UserKey:      fmt.Sprintf("flush%d-user%d", flush, i),
			CreationDate: 1617970547,
			Key:          "my-flag",
			Variation:    "enabled",
			Value:        "v",
			Source:       "SERVER",
		}

		line, _ := event.FormatInJSON()

		events = append(events, event)
		want = append(want, strings.TrimSuffix(string(line), "\n"))
	}

	return events, want
}

func TestExporter_Export_FlushesOfOneSecond(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		filename  string
		flushes   int
		wantFiles int
	}{
		{name: "default name", filename: "", flushes: 5, wantFiles: 5},
		{name: "template with the timestamp", filename: "out-{{ .Timestamp}}.{{ .Format}}", flushes: 3, wantFiles: 3},
		{name: "template without the timestamp appends", filename: "all.{{ .Format}}", flushes: 3, wantFiles: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			exp := &fileexporter.Exporter{OutputDir: dir, Filename: tt.filename}

			want := make([]string, 0, 3*tt.flushes)

			// the clock of the test package is frozen: every flush has the same second
			for flush := range tt.flushes {
				events, lines := flushEvents(flush, 3)
				want = append(want, lines...)

				require.NoError(t, exp.Export(t.Context(), slog.New(slog.DiscardHandler), events))
			}

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)

			got := make([]string, 0, len(want))

			for _, entry := range entries {
				content, readErr := os.ReadFile(filepath.Join(dir, entry.Name()))
				require.NoError(t, readErr)

				got = append(got, strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")...)
			}

			assert.Len(t, entries, tt.wantFiles)
			assert.ElementsMatch(t, want, got)
		})
	}
}
