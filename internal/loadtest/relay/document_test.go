package relay_test

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// writeGeneration writes the files of generation gen of a one-flag fleet to a directory: the flag files first, the flag
// set files last.
func writeGeneration(t *testing.T, dir string, flt *fleet.Fleet, gen int) {
	t.Helper()

	files, err := flt.Files(gen)
	require.NoError(t, err)

	for _, prefix := range []string{fleet.FlagsPrefix, fleet.FlagSetsPrefix} {
		for _, file := range files {
			if !strings.HasPrefix(file.Key, prefix) {
				continue
			}

			full := filepath.Join(dir, filepath.FromSlash(file.Key))
			require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o750))
			require.NoError(t, os.WriteFile(full, file.Body, 0o600))
		}
	}
}

func TestStartDocument(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		doc         func(connection string) string
		wantErr     string
		wantHealthy bool
	}{
		{
			name:        "a valid document",
			doc:         fleet.Bootstrap,
			wantHealthy: true,
		},
		{
			name:    "a document that does not parse",
			doc:     func(string) string { return "version: [" },
			wantErr: "parse the relay bootstrap file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()

			flt, err := fleet.New(
				&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 1, Contexts: 1}, Seed: 1},
			)
			require.NoError(t, err)

			writeGeneration(t, dir, flt, fleet.First)

			rel, err := relay.StartDocument(
				tt.doc(fmt.Sprintf("{type: file, path: %q}", dir)),
				nil,
				&relay.Options{Listen: true, ReadySeconds: 60},
			)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, rel)

				return
			}

			require.NoError(t, err)
			t.Cleanup(rel.Close)

			assert.NotEmpty(t, rel.BaseURL)
		})
	}
}

func TestStartDocument_LatestFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	flt, err := fleet.New(
		&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 1, Contexts: 1}, Seed: 1},
	)
	require.NoError(t, err)

	writeGeneration(t, dir, flt, fleet.First)
	writeGeneration(t, dir, flt, fleet.Reload)

	rel, err := relay.StartDocument(
		fleet.Bootstrap(fmt.Sprintf("{type: file, path: %q}", dir)),
		nil,
		&relay.Options{ReadySeconds: 60},
	)
	require.NoError(t, err)
	t.Cleanup(rel.Close)

	served, err := rel.Refresh(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 1, served, "the relay starts on the newest files: its first generation")
}

func TestRelay_Refresh(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	flt, err := fleet.New(
		&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 3, Contexts: 1}, Seed: 1},
	)
	require.NoError(t, err)

	writeGeneration(t, dir, flt, fleet.First)

	rel, err := relay.StartDocument(
		fleet.Bootstrap(fmt.Sprintf("{type: file, path: %q}", dir)), nil, &relay.Options{},
	)
	require.NoError(t, err)
	t.Cleanup(rel.Close)

	// nothing new: the relay keeps serving generation 1
	served, err := rel.Refresh(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 1, served)

	writeGeneration(t, dir, flt, fleet.Reload)

	served, err = rel.Refresh(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 2, served)
}

// TestStartDocumentWithManager checks that the function that builds the managers is asked for each exporter of the
// document, by its name, and that the relay has no open stream before a client connects.
func TestStartDocumentWithManager(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		exporters   string
		wantNames   []string
		wantStreams int
	}{
		{name: "one exporter", exporters: "exporters:\n  probe: {kind: log}\n", wantNames: []string{"probe"}},
		{name: "no exporter", exporters: "", wantNames: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()

			flt, err := fleet.New(
				&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 1, Contexts: 1}, Seed: 1},
			)
			require.NoError(t, err)

			writeGeneration(t, dir, flt, fleet.First)

			var (
				mu    sync.Mutex
				names []string
			)

			rel, err := relay.StartDocumentWithManager(
				fleet.Bootstrap(fmt.Sprintf("{type: file, path: %q}", dir))+tt.exporters,
				nil, &relay.Options{Listen: true, ReadySeconds: 60}, nil,
				func(name string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
					mu.Lock()

					names = append(names, name)
					mu.Unlock()

					return exporter.NewManager[events.Event]([]exporter.Config{cfg}, 0, logger)
				},
			)
			require.NoError(t, err)
			t.Cleanup(rel.Close)

			mu.Lock()
			defer mu.Unlock()

			assert.Equal(t, tt.wantNames, names)
			assert.Equal(t, tt.wantStreams, rel.OpenStreams())
		})
	}
}
