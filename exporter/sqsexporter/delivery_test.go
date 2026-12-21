package sqsexporter_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const leakMarker = "event-content-marker"

var errLeak = errors.New(leakMarker)

// cancelAfterAnswer reads the whole answer, then ends the context of the call.
type cancelAfterAnswer struct {
	next   http.RoundTripper
	cancel context.CancelFunc
}

// leakyEvent is an event whose own encoder fails with an error that holds the content of the event.
type leakyEvent struct{ exporter.FeatureEvent }

func sum(values []int) int {
	total := 0
	for _, value := range values {
		total += value
	}

	return total
}

// One of 25 events is refused for a fault of the sender, once. The caller sends the whole flush again, as the
// dispatcher does. No event is lost, the caller gets the error, and the entries sent in all are the ones before the
// refused one, plus the rest of its chunk of ten (a batch cannot stop in the middle of a chunk), plus the 25 of the
// second try. The one-message-per-call exporter of main sent as many as the position of the refused event (position
// plus 25 in all), so the difference is at most the 9 entries that follow the refused one in its chunk.
func TestExporter_Export_SenderFaultCountsOfDeliveries(t *testing.T) {
	t.Parallel()

	const total = 25

	tests := []struct {
		position int
		// wantFirst is the entries received by the first Export; the first-try entries of main were position.
		wantFirst int
	}{
		{position: 1, wantFirst: 10},
		{position: 3, wantFirst: 10},
		{position: 10, wantFirst: 10},
		{position: 11, wantFirst: 20},
		{position: 25, wantFirst: 25},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("position %d", tt.position), func(t *testing.T) {
			t.Parallel()

			fake := newFakeSQS(t, http.StatusOK)
			events := manyEvents(total)
			fake.refuseOnce = body(t, events[tt.position-1])
			exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}

			require.ErrorContains(t, exp.Export(t.Context(), events), "refused", "the caller must get the error")
			assert.Equal(t, tt.wantFirst, sum(fake.callSizes()))

			require.NoError(t, exp.Export(t.Context(), events), "the second try goes through")
			assert.Equal(t, tt.wantFirst+total, sum(fake.callSizes()))

			accepted := fake.acceptedBodies()
			for _, event := range events {
				assert.Contains(t, accepted, body(t, event), "no event is lost")
			}

			mainTotal := tt.position + total
			assert.LessOrEqual(t, sum(fake.callSizes())-mainTotal, 9)
		})
	}
}

func (c cancelAfterAnswer) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := c.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	raw, err := io.ReadAll(resp.Body)
	//nolint:errcheck // best-effort cleanup in test teardown
	_ = resp.Body.Close()

	if err != nil {
		return nil, fmt.Errorf("read the answer: %w", err)
	}

	resp.Body = io.NopCloser(bytes.NewReader(raw))

	c.cancel()

	return resp, nil
}

// Entries refused without a fault of the sender are sent again after a pause, and the pause ends with the context.
func TestExporter_Export_RetryWaitsAndStopsWithContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	fake := newFakeSQS(t, http.StatusOK)
	fake.failOnce = []string{"1"}

	// The context ends once the answer has been read; an hour of pause: the test only ends because the context ends
	// the wait.
	cfg := config(fake, regionEU, keyA)
	cfg.HTTPClient = &http.Client{Transport: cancelAfterAnswer{next: testclient.New(t).Transport, cancel: cancel}}
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: cfg, BaseBackoff: time.Hour, MaxBackoff: time.Hour}

	err := exp.Export(ctx, manyEvents(3))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "retry interrupted")
	assert.Equal(t, []int{3}, fake.callSizes(), "no second call before the pause is over")
}

// A message over 1 MiB in a flush of five can never be sent. Every other event is sent and the export succeeds, so a
// second flush of new events does not send them again; the log names the place and size of the oversize one, not its
// content. Main returned an error after the send, and the caller sent the whole flush again each time.
func TestExporter_Export_OversizeMessageInFlushOfFive(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	events := manyEvents(5)

	huge := event("huge")
	huge.Value = strings.Repeat("x", 1024*1024+1)
	events[2] = huge

	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}
	others := []string{body(t, events[0]), body(t, events[1]), body(t, events[3]), body(t, events[4])}

	var logs bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))

	require.NoError(t, exp.Export(ctx, events))
	assert.Contains(t, logs.String(), "event=2 size=")
	assert.NotContains(t, logs.String(), "huge")
	assert.Equal(t, []int{4}, fake.callSizes())
	assert.Equal(t, others, fake.acceptedBodies())
}

// An event that is skipped is reported to the caller once, in the flush that had it; the other nine are delivered
// once each over five flushes, and there is one log line.
func TestExporter_Export_SkippedEventIsReported(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	all := manyEvents(10)

	huge := event("huge")
	huge.Value = strings.Repeat("x", 1024*1024+1)
	all[3] = huge

	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}

	var logs bytes.Buffer

	skips := &exporter.SkipCounter{}
	ctx := exporter.WithSkipCounter(logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil))), skips)

	for i := 0; i < len(all); i += 2 {
		require.NoError(t, exp.Export(ctx, all[i:i+2]))
	}

	want := make([]string, 0, 9)

	for i, evt := range all {
		if i != 3 {
			want = append(want, body(t, evt))
		}
	}

	assert.Equal(t, want, fake.acceptedBodies())
	assert.Equal(t, int64(1), skips.Count())
	assert.Equal(t, 1, strings.Count(logs.String(), "skipping"))
}

func (leakyEvent) MarshalJSON() ([]byte, error) { return nil, errLeak }

// The log line of a skipped event names its place and the type of the error, never the error text, which can hold
// the content of the event; the event is still counted skipped.
func TestExporter_Export_SkipLogHoldsNoEventContent(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}

	var logs bytes.Buffer

	skips := &exporter.SkipCounter{}
	ctx := exporter.WithSkipCounter(logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil))), skips)

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{event("a"), &leakyEvent{}, event("b")}))

	assert.NotContains(t, logs.String(), leakMarker)
	assert.Contains(t, logs.String(), "event=1")
	assert.Contains(t, logs.String(), "reason=encode")
	assert.Equal(t, int64(1), skips.Count())
}
