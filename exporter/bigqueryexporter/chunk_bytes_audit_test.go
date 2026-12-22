package bigqueryexporter_test

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/bigqueryexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestExporter_Export_ByteChunking(t *testing.T) {
	t.Parallel()

	bigEvent := func(key string, payloadBytes int) *exporter.FeatureEvent {
		return &exporter.FeatureEvent{
			Kind:         fixtures.KindFeature,
			ContextKind:  "",
			UserKey:      "u",
			CreationDate: 1,
			Key:          key,
			Variation:    "v",
			Value:        strings.Repeat("x", payloadBytes),
			Default:      false,
			Version:      "",
			Source:       "",
			Metadata:     nil,
		}
	}

	const twoMiB = 2 * 1024 * 1024

	tests := []struct {
		name        string
		events      []exporter.ExportableEvent
		wantInserts int
	}{
		{
			name: "three 2 MiB rows split into multiple streaming inserts",
			events: []exporter.ExportableEvent{
				bigEvent("a", twoMiB), bigEvent("b", twoMiB), bigEvent("c", twoMiB),
			},
			wantInserts: 3,
		},
		{
			name:        "single oversized row skipped without insert call",
			events:      []exporter.ExportableEvent{bigEvent("huge", 5*1024*1024)},
			wantInserts: 0,
		},
		{
			name:        "small rows fit in one streaming insert",
			events:      []exporter.ExportableEvent{bigEvent("a", 16), bigEvent("b", 16)},
			wantInserts: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeBigQuery(t, statuses{
				dataset: http.StatusOK,
				table:   http.StatusOK,
				insert:  http.StatusOK,
			})
			exp := &bigqueryexporter.Exporter{
				ProjectID:     fakeProject,
				DatasetID:     fixtures.FakeDataset,
				TableName:     featureTable,
				ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
			}

			ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))
			require.NoError(t, exp.Export(ctx, tt.events))
			assert.Len(t, fake.lines(), tt.wantInserts)
		})
	}
}
