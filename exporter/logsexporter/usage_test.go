package logsexporter_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/logsexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		logFormat string
		wantLogs  []string
		wantErr   bool
	}{
		{
			name: "the default format of a usage record",
			wantLogs: []string{
				usagefixture.LogFirst(),
				usagefixture.LogSecond(),
			},
		},
		{
			// the wire format of the default text, pinned on purpose as text
			name: "the wire format of the default format",
			wantLogs: []string{
				`[2025-06-15T12:01:00Z] flagSet="tenant", flag="my-flag", count=42, lastUsed="2025-06-15T12:00:42.017Z"`,
				`[2025-06-15T12:01:00Z] flagSet="other", flag="b-flag", count=1, lastUsed="2025-06-15T12:00:03.000Z"`,
			},
		},
		{
			name: "a format of the operator", logFormat: "{{ .FlagSet}}/{{ .Key}}={{ .Count}}",
			wantLogs: []string{"tenant/my-flag=42", "other/b-flag=1"},
		},
		{name: "a format that reads a feature field", logFormat: "{{ .UserKey}}", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			exp := &logsexporter.Exporter{LogFormat: tt.logFormat}

			err := exp.Export(logctx.With(t.Context(), logger), usagefixture.Records())
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)

			var got []string

			for _, entry := range logs.FilterMessage("usage record").All() {
				text, isText := entry.ContextMap()["event"].(string)
				assert.True(t, isText)

				got = append(got, text)
			}

			assert.Equal(t, tt.wantLogs, got)
			assert.Equal(t, len(tt.wantLogs), logs.Len())
		})
	}
}

// An empty batch does not choose the template: the usage records that come after it are formatted as usage records.
func TestExporter_Export_EmptyBatchFirst(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelInfo)
	ctx := logctx.With(t.Context(), logger)
	exp := &logsexporter.Exporter{}

	require.NoError(t, exp.Export(ctx, nil))
	require.NoError(t, exp.Export(ctx, usagefixture.Records()))

	assert.Equal(t, 2, logs.FilterMessage("usage record").Len())
}
