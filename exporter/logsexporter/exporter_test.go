package logsexporter_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/logsexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// redactingEvent embeds a feature event and redacts the user key in its own CSV formatting.
type redactingEvent struct {
	*exporter.FeatureEvent
}

func TestLog_Export(t *testing.T) {
	t.Parallel()

	type fields struct {
		LogFormat string
	}

	type args struct {
		featureEvents []exporter.ExportableEvent
	}

	tests := []struct {
		name        string
		fields      fields
		expectedLog string
		args        args
		wantErr     bool
	}{
		{
			name:   "Default format",
			fields: fields{LogFormat: ""},
			args: args{featureEvents: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			}},
			expectedLog: "feature event event=\\[" + testhelpers.RFC3339Regex + "\\] user=\"ABCD\", flag=\"random-key\", " +
				"value=\"YO\"\n",
		},
		{
			name: "Custom format",
			fields: fields{
				LogFormat: "key=\"{{ .Key}}\"",
			},
			args: args{featureEvents: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			}},
			expectedLog: "feature event event=key=\"random-key\"\n",
		},
		{
			name: "LogFormat error",
			fields: fields{
				LogFormat: "key=\"{{ .Key}\" [{{ .FormattedDate}}]",
			},
			args: args{featureEvents: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			}},
			expectedLog: "^feature event event=\\[" + testhelpers.RFC3339Regex +
				"\\] user=\"ABCD\", flag=\"random-key\", value=\"YO\"\n",
		},
		{
			name: "Field does not exist",
			fields: fields{
				LogFormat: "key=\"{{ .UnknownKey}}\" [{{ .FormattedDate}}]",
			},
			args: args{featureEvents: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			}},
			expectedLog: "^feature event event=\\[" + testhelpers.RFC3339Regex +
				"\\] user=\"ABCD\", flag=\"random-key\", value=\"YO\"\n",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logsExp := &logsexporter.Exporter{
				LogFormat: tt.fields.LogFormat,
			}

			logFile, err := os.CreateTemp(t.TempDir(), "")
			require.NoError(t, err)

			textHandler := slogutil.PlainHandler{Writer: logFile}
			logger := slog.New(&textHandler)
			err = logsExp.Export(logctx.With(context.Background(), logger), tt.args.featureEvents)

			if tt.wantErr {
				assert.Error(t, err, "It should return an error")

				return
			}

			require.NoError(t, err, "the exporter should not throw errors")

			logContent, err := os.ReadFile(logFile.Name())
			require.NoError(t, err)
			assert.Regexp(t, tt.expectedLog, string(logContent))
		})
	}
}

func TestLog_IsBulk(t *testing.T) {
	t.Parallel()

	exp := logsexporter.Exporter{}
	assert.False(t, exp.IsBulk(), "File exporter is not a bulk exporter")
}

func (redactingEvent) FormatInCSV(*template.Template) ([]byte, error) {
	return []byte("redacted\n"), nil
}

// TestLog_Export_WrapperKeepsOwnFormatting checks that an event type that embeds a built-in event and overrides
// FormatInCSV is logged with its own text, not with the formatting of the embedded event.
func TestLog_Export_WrapperKeepsOwnFormatting(t *testing.T) {
	t.Parallel()

	event := redactingEvent{FeatureEvent: &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: fixtures.UserKeyAnonymous, UserKey: "secret-user",
		CreationDate: 1617970547, Key: fixtures.UserKeyRandom, Variation: fixtures.VariationDefault, Value: "YO",
		Default: false, Version: "", Source: "", Metadata: nil,
	}}

	logFile, err := os.CreateTemp(t.TempDir(), "")
	require.NoError(t, err)

	logger := slog.New(&slogutil.PlainHandler{Writer: logFile})
	logsExp := &logsexporter.Exporter{}

	require.NoError(t, logsExp.Export(logctx.With(context.Background(), logger), []exporter.ExportableEvent{event}))

	logContent, err := os.ReadFile(logFile.Name())
	require.NoError(t, err)
	assert.Contains(t, string(logContent), "redacted")
	assert.NotContains(t, string(logContent), "secret-user")
}
