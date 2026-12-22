package logsexporter_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/logsexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

func TestExporter_Export_MixedEventKinds(t *testing.T) {
	t.Parallel()

	feature := &exporter.FeatureEvent{
		Kind: "feature", ContextKind: "", UserKey: "u1", CreationDate: 0,
		Key: "f1", Variation: "", Value: true, Default: false, Version: "", Source: "", Metadata: nil,
	}
	tracking := &exporter.TrackingEvent{
		Kind: "tracking", ContextKind: "", UserKey: "u1", CreationDate: 0,
		Key: "ev1", EvaluationContext: nil, TrackingDetails: nil,
	}
	usage := &exporter.UsageEvent{Kind: "usage", FlagSet: "s1", Key: "f1", Count: 3}

	tests := []struct {
		name     string
		events   []exporter.ExportableEvent
		wantLogs int
	}{
		{name: "feature first", events: []exporter.ExportableEvent{feature, tracking, usage}, wantLogs: 3},
		{name: "tracking first", events: []exporter.ExportableEvent{tracking, feature, usage}, wantLogs: 3},
		{name: "usage first", events: []exporter.ExportableEvent{usage, feature, tracking}, wantLogs: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			ctx := logctx.With(t.Context(), logger)
			exp := &logsexporter.Exporter{}

			require.NoError(t, exp.Export(ctx, tt.events))
			assert.Equal(t, tt.wantLogs, logs.Len())
		})
	}
}
