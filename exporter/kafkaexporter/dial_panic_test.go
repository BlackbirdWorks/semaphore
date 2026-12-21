package kafkaexporter_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
)

var errStrategyPanic = errors.New("the balance strategy panicked")

// panicStrategy is a balance strategy whose validation hook panics at one of its calls, after it told that the call
// came and waited for release (when they are set). The validation of a producer configuration asks every strategy of
// Consumer.Group.Rebalance.GroupStrategies which protocols it supports, once for each validation: the exporter
// validates the configuration when it prepares it (under its lock), and the client of the producer validates it
// again when the dial makes it.
type panicStrategy struct {
	sarama.BalanceStrategy

	reached chan struct{}
	release chan struct{}
	calls   *atomic.Int32
	panicAt int32
}

func (s panicStrategy) SupportedProtocols() []sarama.RebalanceProtocol {
	if s.calls.Add(1) != s.panicAt {
		return []sarama.RebalanceProtocol{sarama.RebalanceProtocolEager}
	}

	if s.reached != nil {
		close(s.reached)
	}

	if s.release != nil {
		<-s.release
	}

	panic(errStrategyPanic)
}

// refusingConfig is a producer configuration with the strategy, aimed at an address that refuses the connection at
// once.
func refusingConfig(t *testing.T, strategy panicStrategy) (*sarama.Config, string) {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := listener.Addr().String()
	require.NoError(t, listener.Close())

	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Metadata.Retry.Max = 0
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{strategy}

	return config, addr
}

// A dial that panics (here through the strategy, which the client of the producer asks when it validates the
// configuration) settles its reservation, and the panic goes on to its caller: the flush that waited for the dial
// gets an error at once (not when its own context ends), and the next flush dials again.
func TestExporter_PanickingDialSettlesTheReservation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// the channels are made in the bubble: a wait on them is a durable wait
		strategy := panicStrategy{
			calls: &atomic.Int32{}, panicAt: 2, reached: make(chan struct{}), release: make(chan struct{}),
		}
		config, addr := refusingConfig(t, strategy)
		exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
			Topic: mockTopic, Addresses: []string{addr}, Config: config,
		}}
		panicked := make(chan any, 1)

		go func() {
			defer func() { panicked <- recover() }()

			//nolint:errcheck // error ignored; test checks state or metrics
			_ = exp.Export(t.Context(), oneEvent())
		}()

		<-strategy.reached

		waited := make(chan error, 1)

		go func() { waited <- exp.Export(t.Context(), oneEvent()) }()

		// the waiter is parked behind the dial before the dial panics
		synctest.Wait()
		close(strategy.release)

		assert.Equal(t, errStrategyPanic, <-panicked, "the panic reaches the caller of the dial")

		waitErr := <-waited
		require.Error(t, waitErr)
		require.NotErrorIs(t, waitErr, context.Canceled)
		require.NotErrorIs(t, waitErr, context.DeadlineExceeded)

		// the next flush dials again: it ends with the refusal of the address, not with a wait
		next := exp.Export(t.Context(), oneEvent())
		require.Error(t, next)
		require.NotErrorIs(t, next, kafkaexporter.ErrClosed)
		assert.NotContains(t, next.Error(), "did not finish")

		require.NoError(t, exp.Close())
	})
}

// A preparation that panics under the lock of the exporter (here through the strategy, which the validation of the
// configuration asks) does not keep the lock: Close returns, and the exporter is closed.
func TestExporter_PanickingPreparationReleasesTheLock(t *testing.T) {
	t.Parallel()

	config, addr := refusingConfig(t, panicStrategy{calls: &atomic.Int32{}, panicAt: 1})
	exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
		Topic: mockTopic, Addresses: []string{addr}, Config: config,
	}}

	//nolint:errcheck // call is expected to panic in test
	require.PanicsWithValue(t, errStrategyPanic, func() { _ = exp.Export(t.Context(), oneEvent()) })

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	closed := make(chan error, 1)

	go func() { closed <- exp.Close() }()

	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-ctx.Done():
		require.FailNow(t, "Close waited for the lock of the panicked preparation")
	}

	assert.ErrorIs(t, exp.Export(t.Context(), oneEvent()), kafkaexporter.ErrClosed)
}
