package segment_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

// planeConn is the name of the connection of the control plane in the bootstrap file of the test.
const (
	planeConn    = "src"
	planeChannel = "stable"
)

// TestRun_planeOverHTTP reads the manifest and its segments object from an HTTP server, and resolves the segment from
// them, like the relay does.
func TestRun_planeOverHTTP(t *testing.T) {
	t.Parallel()

	doc := []byte(segmentsDoc)
	manifest := controlplane.Manifest{
		APIVersion: controlplane.APIVersion,
		Kind:       controlplane.DocumentKindManifest,
		Channel:    planeChannel,
		Generation: 1,
		Objects: []controlplane.ManifestObject{
			{
				Name:       "segs",
				Kind:       controlplane.KindSegments,
				Connection: planeConn,
				Key:        "segs.yaml",
				Format:     controlplane.FormatYAML,
				Checksum:   controlplane.ChecksumOf(doc),
				Size:       int64(len(doc)),
			},
		},
	}

	raw, err := json.Marshal(&manifest)
	require.NoError(t, err)

	files := map[string][]byte{"/control/manifest.json": raw, "/control/segs.yaml": doc}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, found := files[r.URL.Path]
		if !found {
			http.NotFound(w, r)

			return
		}

		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)

	const configFile = "http.yaml"

	boot := "version: 2\nconnections:\n  fast: {type: valkey, addresses: [\"127.0.0.1:6380\"]}\n" +
		"  " + planeConn + ": {type: http, url: \"" + srv.URL + "/control\"}\n" +
		"controlPlane: {connection: " + planeConn + ", manifest: {key: manifest.json}}\n"
	store := admintest.New()

	var out, errOut bytes.Buffer

	deps := segment.Deps{
		Stdin:    strings.NewReader("a\nb\n"),
		ReadFile: func(string) ([]byte, error) { return []byte(boot), nil },
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (segmentadmin.Store, error) {
			return store, nil
		},
	}

	err = segment.Run(t.Context(), []string{
		cmdImport, flagFrom, "-", flagConfig, configFile, flagSegment, segVIP,
	}, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	require.NoError(t, err, errOut.String())
	assert.Equal(t, []string{"a", "b"}, store.Members(liveKey))
}
