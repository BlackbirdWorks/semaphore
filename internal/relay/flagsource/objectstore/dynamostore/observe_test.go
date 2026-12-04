package dynamostore_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

const marker = "planted-flag-content-9c1d"

// lockedBuffer is a log destination that the goroutines of a test can write.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

// everyText is every name, key, value and description of a span, as one text.
func everyText(span *tracetest.SpanStub) string {
	var out strings.Builder

	out.WriteString(span.Name + "\n" + span.Status.Description + "\n")

	for _, attr := range span.Attributes {
		out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
	}

	for _, event := range span.Events {
		out.WriteString(event.Name + "\n")

		for _, attr := range event.Attributes {
			out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
		}
	}

	return out.String()
}

func TestStore_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure     *dynamofake.Failure
		name        string
		wantErrSpan bool
	}{
		{name: "a read"},
		{
			name:        "a refused read",
			failure:     &dynamofake.Failure{Status: 400, Code: "AccessDeniedException", Message: "not allowed"},
			wantErrSpan: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exporter := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))

			srv := dynamofake.New(t)
			srv.SetTable(table, `{"flag":{"S":"a"},"note":{"S":"`+marker+`"}}`)

			if tt.failure != nil {
				srv.Fail(*tt.failure)
			}

			store := dynamostore.New(tracedFactory(t, srv.URL(), tracing.New(provider, nil, nil)), connName, nil)

			_, err := read(t.Context(), store, keyFlags, "")
			assert.Equal(t, tt.wantErrSpan, err != nil)

			spans := exporter.GetSpans()
			require.NotEmpty(t, spans, "the SDK records a client span for the call")

			var scans int

			for i := range spans {
				text := everyText(&spans[i])
				if strings.Contains(spans[i].Name, "Scan") {
					scans++
				}

				for _, secret := range []string{marker, accessKey, secretKey, keyFlags} {
					assert.NotContains(t, text, secret)
				}
			}

			assert.Positive(t, scans)
		})
	}
}

func TestStore_Logging(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		items     []string
		wantLogs  []string
		wantLines int
	}{
		{name: "clean table logs nothing", items: []string{itemA}},
		{
			name:      "items that are no flags are counted",
			items:     []string{itemA, `{"x":{"S":"` + marker + `"}}`, `{"flag":{"S":"b"},"blob":{"B":"AAEC"}}`},
			wantLines: 1, wantLogs: []string{"left out", `"items":2`, `"table":"flags"`, `"connection":"flags-db"`},
		},
		{
			name: "a name used twice is warned about",
			items: []string{
				`{"flag":{"S":"a"},"v":{"S":"` + marker + `"}}`, `{"flag":{"S":"a"},"v":{"S":"0"}}`,
			},
			wantLines: 1, wantLogs: []string{"used by several items", `"replaced":1`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := &lockedBuffer{}
			logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))

			srv := dynamofake.New(t)
			srv.SetTable(table, tt.items...)

			store := dynamostore.New(factoryOn(t, srv.URL(), settings{}), connName, logger)

			first, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			// the same table again: not modified, and the line is not logged again
			_, err = read(t.Context(), store, keyFlags, first.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			assert.Equal(t, tt.wantLines, strings.Count(out.String(), "dynamodb table: "),
				"one line when the condition appears, none at the next poll")
			assert.NotContains(t, out.String(), marker)
			assert.NotContains(t, out.String(), secretKey)

			if len(tt.wantLogs) == 0 {
				assert.Empty(t, out.String())
			}

			assert.Equal(t, tt.wantLines, strings.Count(out.String(), `"component":"dynamostore"`),
				"each line of the store carries its component")

			// the service logger that the store was given is not changed: its own lines carry no component
			logger.Info("service line")
			assert.NotContains(t, lastLine(out.String()), `"component"`)

			for _, want := range tt.wantLogs {
				assert.Contains(t, out.String(), want)
			}
		})
	}
}

// lastLine is the last line of a log text.
func lastLine(text string) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")

	return lines[len(lines)-1]
}

// The line of the items that are left out comes again when their number changes, and after the condition cleared and
// came back: a poll of the same state logs nothing.
func TestStore_Logging_OnChange(t *testing.T) {
	t.Parallel()

	bad := `{"x":{"S":"` + marker + `"}}`

	out := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))

	srv := dynamofake.New(t)
	store := dynamostore.New(factoryOn(t, srv.URL(), settings{}), connName, logger)

	// wantLines counts the lines written so far, not the ones of the step
	steps := []struct {
		name      string
		items     []string
		wantLines int
	}{
		{name: "one item left out", items: []string{itemA, bad}, wantLines: 1},
		{name: "the same state", items: []string{itemA, bad}, wantLines: 1},
		{name: "two items left out", items: []string{itemA, bad, `{"y":{"N":"1"}}`}, wantLines: 2},
		{name: "clean again", items: []string{itemA}, wantLines: 2},
		{name: "one item left out again", items: []string{itemA, bad}, wantLines: 3},
	}

	for _, step := range steps {
		srv.SetTable(table, step.items...)

		_, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err, step.name)
		assert.Equal(t, step.wantLines, strings.Count(out.String(), "dynamodb table: "), step.name)
	}
}
