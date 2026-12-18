package sqsexporter_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
)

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

// cancelAfterAnswer reads the whole answer, then ends the context of the call.
type cancelAfterAnswer struct{ cancel context.CancelFunc }

func (c cancelAfterAnswer) RoundTrip(req *http.Request) (*http.Response, error) {
	// The request goes to a local server on loopback, so the timeouts of pkgs/httpclient add nothing.
	resp, err := http.DefaultTransport.RoundTrip(req) //nolint:forbidigo // reason in the comment above
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	raw, err := io.ReadAll(resp.Body)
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
	cfg.HTTPClient = &http.Client{Transport: cancelAfterAnswer{cancel: cancel}}
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: cfg, BaseBackoff: time.Hour, MaxBackoff: time.Hour}

	err := exp.Export(ctx, manyEvents(3))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "retry interrupted")
	assert.Equal(t, []int{3}, fake.callSizes(), "no second call before the pause is over")
}

// A message over 1 MiB in a flush of five can never be sent. Main sent one call per message: the events before it
// were in, it was refused, the events after it were never sent, and the caller sent the flush again each time. Now
// every other event is sent, then the export names the oversize one (its place and size, not its content). A second
// call, as the caller makes, sends the others again (at least once) and gives the same error: the same loop as on main
// with the same events resent, plus the events after the poison one, which main never delivered.
func TestExporter_Export_OversizeMessageInFlushOfFive(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	events := manyEvents(5)

	huge := event("huge")
	huge.Value = strings.Repeat("x", 1024*1024+1)
	events[2] = huge

	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}
	others := []string{body(t, events[0]), body(t, events[1]), body(t, events[3]), body(t, events[4])}

	err := exp.Export(t.Context(), events)
	require.ErrorContains(t, err, "event 2 of the flush")
	require.ErrorContains(t, err, "1 events are over the 1048576 bytes")
	assert.NotContains(t, err.Error(), "huge")
	assert.Equal(t, []int{4}, fake.callSizes())
	assert.Equal(t, others, fake.acceptedBodies())

	require.ErrorContains(t, exp.Export(t.Context(), events), "event 2 of the flush")
	assert.Equal(t, []int{4, 4}, fake.callSizes())
	assert.Equal(t, append(slices.Clone(others), others...), fake.acceptedBodies())
}
