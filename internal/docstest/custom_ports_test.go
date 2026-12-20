package docstest_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/retriever"
)

const (
	customRetrieverPage   = guideRoot + "/reference/custom-retriever-ports.md"
	customExporterPage    = guideRoot + "/reference/custom-exporter-ports.md"
	customRetrieverSource = "custom_retriever_ports_test.go"
	customExporterSource  = "custom_exporter_ports_test.go"

	beginMark = "// docs:begin "
	endMark   = "// docs:end "
	flagKey   = "my-flag"
)

// The custom retriever and the custom exporter of the pages work in the library, and each page shows exactly this code.
func TestCustomPortExamplesWorkAndArePublishedAsWritten(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		page string
		mark string
		file string
	}{
		{name: "retriever", page: customRetrieverPage, mark: "retriever", file: customRetrieverSource},
		{name: "exporter", page: customExporterPage, mark: "exporter", file: customExporterSource},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code := region(t, readText(t, tt.file), tt.mark)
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
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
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
