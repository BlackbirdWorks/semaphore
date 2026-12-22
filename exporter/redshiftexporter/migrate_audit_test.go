package redshiftexporter_test

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestExporter_AutoMigrate_PerTable(t *testing.T) {
	t.Parallel()

	trackingEvents := []exporter.ExportableEvent{
		&exporter.TrackingEvent{
			Kind: "tracking", ContextKind: "user", UserKey: "u1", CreationDate: 1,
			Key: "ev1", EvaluationContext: nil, TrackingDetails: nil,
		},
	}

	tests := []struct {
		name        string
		batches     [][]exporter.ExportableEvent
		wantCreates int
	}{
		{
			name:        "feature then tracking migrates both tables",
			batches:     [][]exporter.ExportableEvent{featureOnly(), trackingEvents},
			wantCreates: 2,
		},
		{
			name:        "same table twice migrates once",
			batches:     [][]exporter.ExportableEvent{featureOnly(), featureOnly()},
			wantCreates: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeRedshift(t, &behaviour{})
			exp := (&settings{
				Cluster:     fixtures.MyCluster,
				Database:    fixtures.DatabaseAnalytics,
				AutoMigrate: true,
			}).exporter(fake.url)
			ctx := logctx.With(t.Context(), slog.New(slog.DiscardHandler))

			for _, batch := range tt.batches {
				require.NoError(t, exp.Export(ctx, batch))
			}

			creates := 0

			for _, sent := range fake.batches() {
				for _, sql := range sent.Sqls {
					if strings.HasPrefix(sql, "CREATE TABLE IF NOT EXISTS") {
						creates++
					}
				}
			}

			assert.Equal(t, tt.wantCreates, creates)
		})
	}
}
