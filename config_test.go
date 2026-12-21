package semaphore_test

import (
	"context"
	"log/slog"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/retriever/githubretriever"
	"github.com/blackbirdworks/semaphore/retriever/gitlabretriever"
	"github.com/blackbirdworks/semaphore/retriever/httpretriever"
	"github.com/blackbirdworks/semaphore/retriever/s3retrieverv2"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	init123 = "init-123"
)

const undefinedSegmentFlags = `
flag:
  variations:
    on: true
    off: false
  targeting:
    - name: beta
      query: 'targetingKey in segment("beta")'
      variation: on
  defaultRule:
    variation: off
`

var _ retriever.InitializableRetriever = (*contextRecordingRetriever)(nil)

// contextKey is the type of the keys of the values the tests put in a context.
type contextKey string

type contextRecordingRetriever struct {
	initVal        any
	retrieveVal    any
	shutdownVal    any
	key            contextKey
	initNonNil     bool
	retrieveNonNil bool
	shutdownNonNil bool
}

// textRetriever serves a fixed flag file.
type textRetriever struct{ text string }

func (r *contextRecordingRetriever) Retrieve(ctx context.Context) ([]byte, error) {
	r.retrieveNonNil = ctx != nil
	if ctx != nil {
		r.retrieveVal = ctx.Value(r.key)
	}

	return []byte("flag:\n  variations:\n    on: true\n    off: false\n  defaultRule:\n    variation: on\n"), nil
}

func (r *contextRecordingRetriever) Init(ctx context.Context, _ *string) error {
	r.initNonNil = ctx != nil
	if ctx != nil {
		r.initVal = ctx.Value(r.key)
	}

	return nil
}

func (r *contextRecordingRetriever) Shutdown(ctx context.Context) error {
	r.shutdownNonNil = ctx != nil
	if ctx != nil {
		r.shutdownVal = ctx.Value(r.key)
	}

	return nil
}

func (*contextRecordingRetriever) Status() retriever.Status {
	return retriever.RetrieverReady
}

func TestConfig_Initialize(t *testing.T) {
	t.Parallel()

	t.Run("adjust polling interval", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name            string
			pollingInterval time.Duration
			want            time.Duration
		}{
			{
				name:            "empty",
				pollingInterval: 0,
				want:            60 * time.Second,
			},
			{
				name:            "lower than minimum",
				pollingInterval: 1 * time.Millisecond,
				want:            1 * time.Second,
			},
			{
				name:            "valid",
				pollingInterval: 42 * time.Minute,
				want:            42 * time.Minute,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				cfg := semaphore.Config{
					PollingInterval:                 tt.pollingInterval,
					Retriever:                       nil,
					LeveledLogger:                   nil,
					Name:                            nil,
					EvaluationContextEnrichment:     nil,
					Segments:                        nil,
					SegmentProvider:                 nil,
					PersistentFlagConfigurationFile: "",
					FileFormat:                      "",
					Environment:                     "",
					Notifiers:                       nil,
					DataExporters:                   nil,
					Retrievers:                      nil,
					DataExporter: semaphore.DataExporter{
						Exporter:          nil,
						ExporterEventType: "",
						FlushInterval:     0,
						MaxEventInMemory:  0,
						MaxQueuedEvents:   0,
					},
					EventQueueSize:             0,
					ExporterCleanQueueInterval: 0,
					StartWithRetrieverError:    false,
					Offline:                    false,
					DisableNotifierOnInit:      false,
					EnablePollingJitter:        false,
				}
				cfg.Initialize()

				assert.Equal(t, tt.want, cfg.PollingInterval)
			})
		}
	})
}

func TestConfig_GetRetrievers(t *testing.T) {
	t.Parallel()

	type fields struct {
		Retriever       retriever.Retriever
		PollingInterval time.Duration
	}

	tests := []struct {
		name    string
		fields  fields
		want    string
		wantErr bool
	}{
		{
			name: "File retriever",
			fields: fields{
				PollingInterval: 3 * time.Second,
				Retriever:       &fileretriever.Retriever{Path: "file-example.yaml"},
			},
			want:    "*fileretriever.Retriever",
			wantErr: false,
		},
		{
			name: "S3 retriever",
			fields: fields{
				PollingInterval: 3 * time.Second,
				Retriever: &s3retrieverv2.Retriever{
					Bucket: "tpoi-test",
					Item:   "flag-config.yaml",
				},
			},
			want:    "*s3retrieverv2.Retriever",
			wantErr: false,
		},
		{
			name: "HTTP retriever",
			fields: fields{
				PollingInterval: 3 * time.Second,
				Retriever: &httpretriever.Retriever{
					URL:    "http://example.com/flag-config.yaml",
					Method: http.MethodGet,
				},
			},
			want:    "*httpretriever.Retriever",
			wantErr: false,
		},
		{
			name: "Github retriever",
			fields: fields{
				PollingInterval: 3 * time.Second,
				Retriever: &githubretriever.Retriever{
					RepositorySlug: "thomaspoignant/go-feature-flag",
					FilePath:       fixtures.FlagConfigYAMLPath,
					GithubToken:    "XXX",
				},
			},
			want:    "*githubretriever.Retriever",
			wantErr: false,
		},
		{
			name: "Gitlab retriever",
			fields: fields{
				PollingInterval: 3 * time.Second,
				Retriever: &gitlabretriever.Retriever{
					BaseURL:        "https://gitlab.com/",
					RepositorySlug: "ruairi2/go-feature-flags-config",
					FilePath:       "flag-config.yaml",
					GitlabToken:    "XXX",
				},
			},
			want:    "*gitlabretriever.Retriever",
			wantErr: false,
		},
		{
			name: "No retriever",
			fields: fields{
				PollingInterval: 3 * time.Second,
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &semaphore.Config{
				PollingInterval:                 tt.fields.PollingInterval,
				Retriever:                       tt.fields.Retriever,
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			}
			got, err := cfg.GetRetrievers()
			assert.Equal(t, tt.wantErr, err != nil)

			if err == nil {
				assert.Equal(t, tt.want, reflect.ValueOf(got[0]).Type().String())
			}
		})
	}
}

func TestOfflineConfig(t *testing.T) {
	t.Parallel()

	cfg := semaphore.Config{
		Offline:                         true,
		Retriever:                       nil,
		LeveledLogger:                   nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		PollingInterval:            0,
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	}
	assert.True(t, cfg.IsOffline())
	cfg.SetOffline(false)
	assert.False(t, cfg.IsOffline())
}

func TestConfig_GetDataExporters(t *testing.T) {
	t.Parallel()

	type fields struct {
		DataExporters []semaphore.DataExporter
		DataExporter  semaphore.DataExporter
	}

	tests := []struct {
		name   string
		want   []semaphore.DataExporter
		fields fields
	}{
		{
			name:   "No data exporter",
			fields: fields{},
			want:   []semaphore.DataExporter{},
		},
		{
			name: "Single data exporter",
			fields: fields{
				DataExporter: semaphore.DataExporter{
					FlushInterval:    10 * time.Second,
					MaxEventInMemory: 100,
				},
			},
			want: []semaphore.DataExporter{
				{
					FlushInterval:    10 * time.Second,
					MaxEventInMemory: 100,
				},
			},
		},
		{
			name: "Multiple data exporters",
			fields: fields{
				DataExporters: []semaphore.DataExporter{
					{
						FlushInterval:    20 * time.Second,
						MaxEventInMemory: 200,
					},
					{
						FlushInterval:    30 * time.Second,
						MaxEventInMemory: 300,
					},
				},
			},
			want: []semaphore.DataExporter{
				{
					FlushInterval:    20 * time.Second,
					MaxEventInMemory: 200,
				},
				{
					FlushInterval:    30 * time.Second,
					MaxEventInMemory: 300,
				},
			},
		},
		{
			name: "Both single and multiple data exporters",
			fields: fields{
				DataExporter: semaphore.DataExporter{
					FlushInterval:    10 * time.Second,
					MaxEventInMemory: 100,
				},
				DataExporters: []semaphore.DataExporter{
					{
						FlushInterval:    20 * time.Second,
						MaxEventInMemory: 200,
					},
					{
						FlushInterval:    30 * time.Second,
						MaxEventInMemory: 300,
					},
				},
			},
			want: []semaphore.DataExporter{
				{
					FlushInterval:    10 * time.Second,
					MaxEventInMemory: 100,
				},
				{
					FlushInterval:    20 * time.Second,
					MaxEventInMemory: 200,
				},
				{
					FlushInterval:    30 * time.Second,
					MaxEventInMemory: 300,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &semaphore.Config{
				DataExporter:                    tt.fields.DataExporter,
				DataExporters:                   tt.fields.DataExporters,
				Retriever:                       nil,
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				Retrievers:                      nil,
				PollingInterval:                 0,
				EventQueueSize:                  0,
				ExporterCleanQueueInterval:      0,
				StartWithRetrieverError:         false,
				Offline:                         false,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			}
			got := cfg.GetDataExporters()
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestNewWithContext(t *testing.T) {
	t.Parallel()

	const key = contextKey("trace-id")

	tests := []struct {
		wantInitVal     any
		wantRetrieveVal any
		wantShutdownVal any
		name            string
		initVal         string
		closeVal        string
		nilCtx          bool
	}{
		{
			name:            "custom context propagates to retriever lifecycle",
			initVal:         init123,
			closeVal:        "close-456",
			wantInitVal:     init123,
			wantRetrieveVal: init123,
			wantShutdownVal: "close-456",
		},
		{
			name:   "nil context falls back to background context",
			nilCtx: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &contextRecordingRetriever{key: key}

			var initCtx, closeCtx context.Context
			if !tt.nilCtx {
				initCtx = context.WithValue(t.Context(), key, tt.initVal)
				closeCtx = context.WithValue(t.Context(), key, tt.closeVal)
			}

			client, err := semaphore.NewWithContext(initCtx, &semaphore.Config{
				PollingInterval:                 10 * time.Second,
				Retriever:                       rec,
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)
			client.CloseWithContext(closeCtx)

			assert.True(t, rec.initNonNil)
			assert.True(t, rec.retrieveNonNil)
			assert.True(t, rec.shutdownNonNil)
			assert.Equal(t, tt.wantInitVal, rec.initVal)
			assert.Equal(t, tt.wantRetrieveVal, rec.retrieveVal)
			assert.Equal(t, tt.wantShutdownVal, rec.shutdownVal)
		})
	}
}

func (r textRetriever) Retrieve(context.Context) ([]byte, error) { return []byte(r.text), nil }

// TestNew_Logger: the library writes to the logger of the configuration, and nowhere else: the client itself, and
// the evaluation service it builds (a rule that names a segment the catalog lacks is reported there). Without a
// logger it logs nothing and works.
func TestNew_Logger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		wantStarted        int
		noLogger           bool
		wantSegmentWarning bool
	}{
		{name: "the logger of the configuration", wantStarted: 1, wantSegmentWarning: true},
		{name: "no logger", noLogger: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			catalog, err := segment.NewCatalog(segment.Definition{Name: "gamma"})
			require.NoError(t, err)

			cfg := &semaphore.Config{
				Segments:                        catalog,
				PollingInterval:                 time.Hour,
				Retriever:                       textRetriever{text: undefinedSegmentFlags},
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			}

			if !tt.noLogger {
				cfg.LeveledLogger = logger
			}

			client, err := semaphore.New(cfg)
			require.NoError(t, err)

			t.Cleanup(client.Close)

			got, err := client.BoolVariation("flag", ffcontext.NewEvaluationContext("user"), false)
			require.NoError(t, err)
			assert.False(t, got)

			assert.Equal(t, tt.wantStarted, logs.FilterMessage("Semaphore is initialized").Len())
			assert.Equal(
				t,
				tt.wantSegmentWarning,
				logs.FilterMessage("the rule uses a segment that is not defined: it matches nobody").Len() > 0,
				"%v",
				logs.All(),
			)
		})
	}
}
