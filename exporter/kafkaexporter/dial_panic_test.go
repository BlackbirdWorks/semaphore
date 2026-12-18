package kafkaexporter_test

import (
	"context"
	"crypto/tls"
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

var errLoggerPanic = errors.New("the logger panicked")

// panicLogger is a [sarama.StdLogger] that panics at one of its calls, after it told that the call came and waited for
// release (when they are set). The validation of a configuration that holds a TLS setting without TLS writes one line
// to it, and the producer validates the configuration twice: once when the exporter prepares it (two lines), once when the
// client of the producer is made (the third line).
type panicLogger struct {
	reached chan struct{}
	release chan struct{}
	calls   atomic.Int32
	panicAt int32
}

func (l *panicLogger) hit() {
	if l.calls.Add(1) != l.panicAt {
		return
	}

	if l.reached != nil {
		close(l.reached)
	}

	if l.release != nil {
		<-l.release
	}

	panic(errLoggerPanic)
}

func (l *panicLogger) Print(...any)          { l.hit() }
func (l *panicLogger) Printf(string, ...any) { l.hit() }
func (l *panicLogger) Println(...any)        { l.hit() }

// useLogger installs the logger for the test and puts the old one back. The logger is a variable of the process, so
// a test that calls it must not be parallel.
func useLogger(t *testing.T, l sarama.StdLogger) {
	t.Helper()

	previous := sarama.Logger
	sarama.Logger = l

	t.Cleanup(func() { sarama.Logger = previous })
}

// refusedConfig is a producer configuration that makes the validation write a line to the logger, aimed at an
// address that refuses the connection at once.
func refusedConfig(t *testing.T) (*sarama.Config, string) {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := listener.Addr().String()
	require.NoError(t, listener.Close())

	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Metadata.Retry.Max = 0
	config.Net.TLS.Config = &tls.Config{MinVersion: tls.VersionTLS12} // not enabled: the validation says so

	return config, addr
}

// A dial that panics (here through the logger, which the client of the producer calls) settles its reservation, and
// the panic goes on to its caller: the flush that waited for the dial gets an error at once (not when its own context
// ends), and the next flush dials again. Not parallel: the logger of sarama is a variable of the process.
func TestExporter_PanickingDialSettlesTheReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// the channels of the logger are made in the bubble: a wait on them is a durable wait
		logger := &panicLogger{panicAt: 3, reached: make(chan struct{}), release: make(chan struct{})}
		useLogger(t, logger)

		config, addr := refusedConfig(t)

		exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
			Topic: mockTopic, Addresses: []string{addr}, Config: config,
		}}
		panicked := make(chan any, 1)

		go func() {
			defer func() { panicked <- recover() }()

			_ = exp.Export(t.Context(), oneEvent())
		}()

		<-logger.reached

		waited := make(chan error, 1)

		go func() { waited <- exp.Export(t.Context(), oneEvent()) }()

		// the waiter is parked behind the dial before the dial panics
		synctest.Wait()
		close(logger.release)

		assert.Equal(t, errLoggerPanic, <-panicked, "the panic reaches the caller of the dial")

		waitErr := <-waited
		require.Error(t, waitErr)
		assert.NotErrorIs(t, waitErr, context.Canceled)
		assert.NotErrorIs(t, waitErr, context.DeadlineExceeded)

		// the next flush dials again: it ends with the refusal of the address, not with a wait
		next := exp.Export(t.Context(), oneEvent())
		require.Error(t, next)
		assert.NotErrorIs(t, next, kafkaexporter.ErrClosed)
		assert.NotContains(t, next.Error(), "did not finish")

		require.NoError(t, exp.Close())
	})
}

// A preparation that panics under the lock of the exporter (here through the logger, which the validation of the
// configuration calls) does not keep the lock: Close returns, and the next flush goes on. Not parallel, for the same
// reason as above.
func TestExporter_PanickingPreparationReleasesTheLock(t *testing.T) {
	useLogger(t, &panicLogger{panicAt: 1})

	config, addr := refusedConfig(t)

	exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
		Topic: mockTopic, Addresses: []string{addr}, Config: config,
	}}

	require.PanicsWithValue(t, errLoggerPanic, func() { _ = exp.Export(t.Context(), oneEvent()) })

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
