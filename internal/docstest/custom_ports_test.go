package docstest_test

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever"
)

const (
	customRetrieverPage = docsRoot + "/integrations/retrievers/README.md"
	customExporterPage  = docsRoot + "/integrations/exporters/README.md"
	customPortsSource   = "custom_ports_test.go"

	beginMark = "// docs:begin "
	endMark   = "// docs:end "
	flagKey   = "my-flag"
)

// docs:begin retriever

// stringRetriever serves a flag file that it holds in memory.
type stringRetriever struct {
	flags string
	ready atomic.Bool
}

// Init prepares the retriever. The flagset is nil when the retriever has none.
func (r *stringRetriever) Init(ctx context.Context, _ *string) error {
	logctx.From(ctx).InfoContext(ctx, "string retriever ready")
	r.ready.Store(true)

	return nil
}

// Retrieve returns the content of the flag file.
func (r *stringRetriever) Retrieve(context.Context) ([]byte, error) {
	return []byte(r.flags), nil
}

// Shutdown releases what Init acquired.
func (r *stringRetriever) Shutdown(context.Context) error {
	r.ready.Store(false)

	return nil
}

// Status tells whether the retriever may be used.
func (r *stringRetriever) Status() retriever.Status {
	if r.ready.Load() {
		return retriever.RetrieverReady
	}

	return retriever.RetrieverNotReady
}

// docs:end retriever

var _ retriever.InitializableRetriever = (*stringRetriever)(nil)

// docs:begin exporter

// countExporter counts the events that it receives.
type countExporter struct {
	count atomic.Int64
}

// IsBulk is false: each event is sent as soon as it is produced.
func (*countExporter) IsBulk() bool { return false }

// Export receives the events. The logger of the exporter is in the context.
func (e *countExporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	logctx.From(ctx).InfoContext(ctx, "events received", slog.Int("events", len(events)))
	e.count.Add(int64(len(events)))

	return nil
}

// docs:end exporter

var _ exporter.Exporter = (*countExporter)(nil)

// The custom retriever and the custom exporter of the pages work in the library, and each page shows exactly this code.
func TestCustomPortExamplesWorkAndArePublishedAsWritten(t *testing.T) {
	t.Parallel()

	source := readText(t, customPortsSource)

	tests := []struct {
		name string
		page string
		mark string
	}{
		{name: "retriever", page: customRetrieverPage, mark: "retriever"},
		{name: "exporter", page: customExporterPage, mark: "exporter"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code := region(t, source, tt.mark)
			assert.Contains(t, readText(t, tt.page), "```go\n"+code+"```\n")
		})
	}

	flags := "" +
		flagKey + ":\n" +
		"  variations:\n" +
		"    enabled: true\n" +
		"    disabled: false\n" +
		"  defaultRule:\n" +
		"    variation: enabled\n"
	source1 := &stringRetriever{flags: flags}
	sink := &countExporter{}

	client, err := semaphore.New(&semaphore.Config{
		Retriever:                       source1,
		LeveledLogger:                   slog.New(slog.DiscardHandler),
		DataExporters:                   []semaphore.DataExporter{{Exporter: sink, FlushInterval: time.Hour}},
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		Retrievers:                      nil,
		DataExporter:                    semaphore.DataExporter{},
		PollingInterval:                 0,
		EventQueueSize:                  0,
		ExporterCleanQueueInterval:      0,
		StartWithRetrieverError:         false,
		Offline:                         false,
		DisableNotifierOnInit:           false,
		EnablePollingJitter:             false,
	})
	require.NoError(t, err)

	got, err := client.BoolVariation(flagKey, ffcontext.NewEvaluationContext("user-1"), false)
	require.NoError(t, err)
	assert.True(t, got, "the flag of the custom retriever is served")

	client.Close()

	assert.Equal(t, int64(1), sink.count.Load(), "the evaluation reached the custom exporter")
	assert.Equal(t, retriever.RetrieverNotReady, source1.Status(), "Close shut the custom retriever down")
}

// region returns the lines between the begin and end marks of name, without the blank line after the begin mark and
// the one before the end mark, and with a final newline.
func region(t *testing.T, source, name string) string {
	t.Helper()

	_, rest, found := strings.Cut(source, beginMark+name+"\n")
	require.True(t, found, "begin mark of %s", name)

	body, _, found := strings.Cut(rest, endMark+name+"\n")
	require.True(t, found, "end mark of %s", name)

	return strings.TrimSpace(body) + "\n"
}
