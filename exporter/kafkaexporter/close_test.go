package kafkaexporter_test

import (
	"context"
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
)

// closeRaceRuns is how many times the cut send meets Close: the race is a window of a few microseconds.
const closeRaceRuns = 10

// A send that its context cut is still in flight: the broker holds its produce request. Close must not close the
// producer under it (sarama closes its input channel, the send writes to it: a data race under -race); it returns
// after the broker let go. One row cuts the context before Export starts, the other while the broker holds the request.
func TestExporter_Close_CutSendInFlight(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		cutBeforeRun bool
	}{
		{name: "the context is cut before Export starts", cutBeforeRun: true},
		{name: "the context is cut while the broker holds the produce request", cutBeforeRun: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for range closeRaceRuns {
				exp, leader := hungExporter(t)

				cut, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				if tt.cutBeforeRun {
					cancel()
				}

				exportErr := make(chan error, 1)

				go func() { exportErr <- exp.Export(cut, oneEvent()) }()

				if !tt.cutBeforeRun {
					awaitConn(t, leader.reached, "the produce request")
					cancel()
				}

				require.ErrorIs(t, awaitErr(t, exportErr, "the end of Export"), context.Canceled)

				closed := make(chan error, 1)

				go func() { closed <- exp.Close() }()

				leader.release()

				require.NoError(t, awaitErr(t, closed, "the end of Close"))
			}
		})
	}
}

// hungExporter is an exporter whose broker holds every produce request.
func hungExporter(tb testing.TB) (*kafkaexporter.Exporter, *hungLeader) {
	tb.Helper()

	leader := newHungLeader(tb)
	bootstrap := bootstrapPointingTo(tb, leader.listener.Addr().String())
	leader.serve(bootstrap.Addr())

	return &kafkaexporter.Exporter{
		Settings: kafkaexporter.Settings{
			Topic: mockTopic, Addresses: []string{bootstrap.Addr()}, Config: hungProducerConfig(),
		},
	}, leader
}

// Close, called while a send with a live context runs, waits for it: the send ends with the answer of the broker, and
// Close returns after it. The broker received the produce request once.
func TestExporter_Close_WaitsForTheSendInFlight(t *testing.T) {
	t.Parallel()

	exp, leader := hungExporter(t)

	exportErr := make(chan error, 1)

	go func() { exportErr <- exp.Export(t.Context(), oneEvent()) }()

	awaitConn(t, leader.reached, "the produce request")

	closed := make(chan error, 1)

	go func() { closed <- exp.Close() }()

	leader.acknowledge(t)

	require.NoError(t, awaitErr(t, exportErr, "the end of Export"), "the broker acknowledged the send")
	require.NoError(t, awaitErr(t, closed, "the end of Close"))
	assert.Equal(t, int64(1), leader.produced.Load(), "the broker received one produce request")
}

func TestExporter_Close_Rows(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want   error
		name   string
		export bool
	}{
		{name: "an Export after Close is refused", export: true, want: kafkaexporter.ErrClosed},
		{
			name:   "an Export after Close of an exporter that never exported is refused",
			export: false,
			want:   kafkaexporter.ErrClosed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
				Topic: mockTopic, Addresses: []string{broker(t, sarama.ErrNoError).Addr()},
				Config: producerConfig(&recorder{}),
			}}

			if tt.export {
				require.NoError(t, exp.Export(t.Context(), oneEvent()))
			}

			require.NoError(t, exp.Close())
			require.NoError(t, exp.Close(), "the second Close")
			require.ErrorIs(t, exp.Export(t.Context(), oneEvent()), tt.want)
		})
	}
}
