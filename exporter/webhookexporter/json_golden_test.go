package webhookexporter_test

import (
	"context"
	"embed"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

//go:embed testdata/fixtures
var goldenFS embed.FS

// The body of the webhook is a wire format and is signed: its bytes and its signature are pinned.
func TestExporter_Export_Golden(t *testing.T) {
	t.Parallel()

	sink := httpsink.New(t, http.StatusOK)

	exp := &webhookexporter.Exporter{
		EndpointURL: sink.URL, Secret: "s3cret", Meta: map[string]string{"hostname": "h<1>", "a": "&"},
	}

	events := []exporter.ExportableEvent{
		&exporter.FeatureEvent{Kind: "feature", UserKey: "u<1>", CreationDate: 1, Key: "k", Variation: "v", Value: 1.5},
		&exporter.FeatureEvent{
			Kind:     "feature",
			UserKey:  "u",
			Key:      "k",
			Value:    map[string]any{"z": nil, "a": []any{}},
			Metadata: map[string]any{},
		},
		&exporter.TrackingEvent{Kind: "tracking", UserKey: "u", Key: "k"},
	}

	require.NoError(t, exp.Export(context.Background(), nil, events))

	reqs := sink.Requests()
	require.Len(t, reqs, 1)

	fixture.Assert(t, goldenFS, "json_golden/body.json", reqs[0].Body)
	fixture.Assert(t, goldenFS, "json_golden/signature.txt", reqs[0].Header.Get("X-Hub-Signature-256"))
}
