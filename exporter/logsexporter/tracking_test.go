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

func TestExporter_Export_Tracking(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		logFormat string
		wantLogs  []string
	}{
		{
			name:     "the default format of a tracking event",
			wantLogs: []string{`[2021-04-09T12:15:47Z] user="u1", event="checkout"`},
		},
		{
			name: "a format of the operator", logFormat: "{{ .UserKey}}/{{ .Key}}",
			wantLogs: []string{"u1/checkout"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			exp := &logsexporter.Exporter{LogFormat: tt.logFormat}

			err := exp.Export(logctx.With(t.Context(), logger), []exporter.ExportableEvent{
				&exporter.TrackingEvent{
					Kind: "tracking", ContextKind: "user", UserKey: "u1", CreationDate: 1617970547, Key: "checkout",
					EvaluationContext: nil, TrackingDetails: nil,
				},
			})
			require.NoError(t, err)

			got := make([]string, 0, len(tt.wantLogs))

			for _, entry := range logs.FilterMessage("tracking event").All() {
				text, isText := entry.ContextMap()["event"].(string)
				assert.True(t, isText)

				got = append(got, text)
			}

			assert.Equal(t, tt.wantLogs, got)
			assert.Equal(t, len(tt.wantLogs), logs.Len())
		})
	}
}
