package kafkaexporter_test

import (
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
)

// closeRaceRuns is how many times the cut send meets Close: the race is a window of a few microseconds.
const closeRaceRuns = 300

// A send that its context cut before the producer took the messages is still in flight: Close must not close the
// producer under it (sarama closes its input channel, the send writes to it: a data race under -race).
func TestExporter_Close_CutSendInFlight(t *testing.T) {
	t.Parallel()

	addresses := []string{broker(t, sarama.ErrNoError).Addr()}

	for range closeRaceRuns {
		exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
			Topic: mockTopic, Addresses: addresses, Config: producerConfig(&recorder{}),
		}}

		require.NoError(t, exp.Export(t.Context(), oneEvent()))

		cut, cancel := context.WithCancel(t.Context())
		cancel()

		// the send may end before the cut is seen: both outcomes leave a send that Close must wait for or find ended
		err := exp.Export(cut, oneEvent())
		if err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}

		require.NoError(t, exp.Close())
	}
}

// hungExporter is an exporter whose broker holds every produce request, with the close timeout of the test.
func hungExporter(tb testing.TB, closeTimeout time.Duration) (*kafkaexporter.Exporter, *hungLeader) {
	tb.Helper()

	leader := newHungLeader(tb)
	bootstrap := bootstrapPointingTo(tb, leader.listener.Addr().String())
	leader.serve(bootstrap.Addr())

	return &kafkaexporter.Exporter{
		CloseTimeout: closeTimeout,
		Settings: kafkaexporter.Settings{
			Topic: mockTopic, Addresses: []string{bootstrap.Addr()}, Config: hungProducerConfig(),
		},
	}, leader
}

// Close, called while a send with a live context runs, waits for it: the send ends with the answer of the broker
// (here the connection that closes), and Close returns after it.
func TestExporter_Close_WaitsForTheSendInFlight(t *testing.T) {
	t.Parallel()

	exp, leader := hungExporter(t, 0)

	exportErr := make(chan error, 1)

	go func() { exportErr <- exp.Export(t.Context(), oneEvent()) }()

	awaitConn(t, leader.reached, "the produce request")

	closed := make(chan error, 1)

	go func() { closed <- exp.Close() }()

	leader.release()

	require.Error(t, awaitErr(t, exportErr, "the end of Export"))
	require.NoError(t, awaitErr(t, closed, "the end of Close"))
}

// A broker that never answers holds the send: Close gives up at its bound, says so, and leaves the producer open; the
// Close after the broker let go succeeds.
func TestExporter_Close_BrokerNeverAnswers(t *testing.T) {
	t.Parallel()

	const bound = 50 * time.Millisecond

	exp, leader := hungExporter(t, bound)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	exportErr := make(chan error, 1)

	go func() { exportErr <- exp.Export(ctx, oneEvent()) }()

	awaitConn(t, leader.reached, "the produce request")
	cancel()
	require.ErrorIs(t, awaitErr(t, exportErr, "the end of Export"), context.Canceled)

	err := exp.Close()
	require.ErrorIs(t, err, kafkaexporter.ErrCloseTimeout)
	require.EqualError(t, err, "close kafka producer: kafka sends still in flight: 1 after 50ms")

	leader.release()

	require.NoError(t, exp.Close())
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
