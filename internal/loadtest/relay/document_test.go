package relay_test

import (
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/filepublish"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// publishDocument publishes the objects of generation gen of a one-flag fleet to a directory and returns the
// manifest generation written.
func publishDocument(t *testing.T, pub *s3publish.Publisher, flt *fleet.Fleet, gen int) uint64 {
	t.Helper()

	objects, err := flt.Objects(gen)
	require.NoError(t, err)

	req := s3publish.Request{Objects: make([]s3publish.Object, len(objects))}
	for i := range objects {
		req.Objects[i] = s3publish.Object{
			Name: objects[i].Name, Kind: objects[i].Kind, Format: controlplane.FormatYAML, Body: objects[i].Body,
		}
	}

	res, err := pub.Publish(t.Context(), req)
	require.NoError(t, err)

	return res.Generation
}

func newPublisher(store s3publish.API) (*s3publish.Publisher, error) {
	return s3publish.New(store, &s3publish.Config{Bucket: "b", Channel: "stable", Connection: "control"})
}

func TestStartDocument(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		doc         func(connection, manifest string) string
		wantErr     string
		wantHealthy bool
	}{
		{
			name: "a valid document",
			doc: func(connection, manifest string) string {
				return fleet.Bootstrap(connection, manifest, "stable")
			},
			wantHealthy: true,
		},
		{
			name:    "a document that does not parse",
			doc:     func(string, string) string { return "version: [" },
			wantErr: "parse the relay bootstrap file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			store, err := filepublish.New(dir)
			require.NoError(t, err)

			flt, err := fleet.New(
				&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 1, Contexts: 1}, Seed: 1},
			)
			require.NoError(t, err)

			pub, err := newPublisher(store)
			require.NoError(t, err)

			require.EqualValues(t, 1, publishDocument(t, pub, flt, fleet.First))

			rel, err := relay.StartDocument(
				tt.doc(
					fmt.Sprintf("{type: file, path: %q}", dir),
					pub.ManifestKey(),
				),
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

func TestStartDocument_LaterGeneration(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := filepublish.New(dir)
	require.NoError(t, err)

	flt, err := fleet.New(
		&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 1, Contexts: 1}, Seed: 1},
	)
	require.NoError(t, err)

	pub, err := newPublisher(store)
	require.NoError(t, err)

	require.EqualValues(t, 1, publishDocument(t, pub, flt, fleet.First))
	require.EqualValues(t, 2, publishDocument(t, pub, flt, fleet.Reload))

	rel, err := relay.StartDocument(
		fleet.Bootstrap(fmt.Sprintf("{type: file, path: %q}", dir), pub.ManifestKey(), "stable"),
		nil,
		&relay.Options{ReadySeconds: 60},
	)
	require.NoError(t, err)
	t.Cleanup(rel.Close)

	served, err := rel.Refresh(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 2, served)
}

func TestRelay_Refresh(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := filepublish.New(dir)
	require.NoError(t, err)

	flt, err := fleet.New(
		&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 3, Contexts: 1}, Seed: 1},
	)
	require.NoError(t, err)

	pub, err := newPublisher(store)
	require.NoError(t, err)

	require.EqualValues(t, 1, publishDocument(t, pub, flt, fleet.First))

	rel, err := relay.StartDocument(
		fleet.Bootstrap(fmt.Sprintf("{type: file, path: %q}", dir), pub.ManifestKey(), "stable"), nil, &relay.Options{},
	)
	require.NoError(t, err)
	t.Cleanup(rel.Close)

	// nothing new: the relay keeps serving generation 1
	served, err := rel.Refresh(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 1, served)

	require.EqualValues(t, 2, publishDocument(t, pub, flt, fleet.Reload))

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
			store, err := filepublish.New(dir)
			require.NoError(t, err)

			flt, err := fleet.New(
				&fleet.Config{Now: clock.Now(), Size: fleet.Size{FlagSets: 1, FlagsPerSet: 1, Contexts: 1}, Seed: 1},
			)
			require.NoError(t, err)

			pub, err := newPublisher(store)
			require.NoError(t, err)

			require.EqualValues(t, 1, publishDocument(t, pub, flt, fleet.First))

			var (
				mu    sync.Mutex
				names []string
			)

			rel, err := relay.StartDocumentWithManager(
				fleet.Bootstrap(fmt.Sprintf("{type: file, path: %q}", dir), pub.ManifestKey(), "stable")+tt.exporters,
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
