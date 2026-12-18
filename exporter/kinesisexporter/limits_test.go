package kinesisexporter_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kinesisexporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// lockedBuffer is a log destination that the exporter and the test can use at the same time.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n, err := b.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("write log buffer: %w", err)
	}

	return n, nil
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// eventOfSize is a feature event whose JSON encoding is exactly size bytes long.
func eventOfSize(t *testing.T, size int) *exporter.FeatureEvent {
	t.Helper()

	evt := &exporter.FeatureEvent{
		Kind:         fixtures.KindFeature,
		Value:        "",
		ContextKind:  "",
		UserKey:      "",
		CreationDate: 0,
		Key:          "",
		Variation:    "",
		Default:      false,
		Version:      "",
		Source:       "",
		Metadata:     nil,
	}

	raw, err := jsonv2.Marshal(evt, jsonkit.Wire())
	require.NoError(t, err)

	evt.Value = strings.Repeat("x", size-len(raw))

	raw, err = jsonv2.Marshal(evt, jsonkit.Wire())
	require.NoError(t, err)
	require.Len(t, raw, size)

	return evt
}

// A Kinesis record is its data and its partition key, 1 MiB at most: an event whose data alone fits but whose record
// does not is skipped with a log line, the others go.
func TestExporter_Export_RecordSizeCountsThePartitionKey(t *testing.T) {
	t.Parallel()

	const keyLength = 256

	tests := []struct {
		name         string
		dataSize     int
		wantSent     int
		wantSkipLogs int
	}{
		{name: "data and key just fit", dataSize: megabyte - keyLength, wantSent: 2, wantSkipLogs: 0},
		{name: "the key makes it one byte too big", dataSize: megabyte - keyLength + 1, wantSent: 1, wantSkipLogs: 1},
		{name: "data alone over the limit", dataSize: megabyte + 1, wantSent: 1, wantSkipLogs: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeKinesis(t, acceptAll)
			logs := &lockedBuffer{}
			exp := &kinesisexporter.Exporter{
				AwsConfig: connection(fake),
				Settings: kinesisexporter.NewSettings(
					kinesisexporter.WithStreamName(testStream),
					kinesisexporter.WithPartitionKey(func(context.Context, exporter.ExportableEvent) string {
						return strings.Repeat("k", keyLength)
					}),
				),
			}

			events := []exporter.ExportableEvent{newEvents(1)[0], eventOfSize(t, tt.dataSize)}
			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil)))

			require.NoError(t, exp.Export(ctx, events))

			sent := 0
			for _, c := range fake.all() {
				sent += len(c.data)
			}

			assert.Equal(t, tt.wantSent, sent)
			assert.Equal(t, tt.wantSkipLogs, strings.Count(logs.String(), "Event is too large"))
		})
	}
}

// An event that is skipped as too large is reported to the caller once, in the flush that had it; the other records
// of the flushes go once each, and there is one log line.
func TestExporter_Export_SkippedEventIsReported(t *testing.T) {
	t.Parallel()

	fake := newFakeKinesis(t, acceptAll)
	logs := &lockedBuffer{}
	exp := &kinesisexporter.Exporter{
		AwsConfig: connection(fake),
		Settings:  kinesisexporter.NewSettings(kinesisexporter.WithStreamName(testStream)),
	}

	skips := &exporter.SkipCounter{}
	ctx := exporter.WithSkipCounter(logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil))), skips)

	all := newEvents(10)
	all[3] = eventOfSize(t, megabyte+1)

	// five flushes of two events
	for i := 0; i < len(all); i += 2 {
		require.NoError(t, exp.Export(ctx, all[i:i+2]))
	}

	sent := 0
	for _, c := range fake.all() {
		sent += len(c.data)
	}

	assert.Equal(t, 9, sent)
	assert.Equal(t, int64(1), skips.Count())
	assert.Equal(t, 1, strings.Count(logs.String(), "Event is too large"))
}
