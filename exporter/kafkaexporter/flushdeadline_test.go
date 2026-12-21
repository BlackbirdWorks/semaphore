package kafkaexporter_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	// hungLeaderID is the broker id of the leader of the topic that never answers.
	hungLeaderID = 2
	// frameLengthBytes is the size of the length that opens each request of the protocol.
	frameLengthBytes = 4
	// apiKeyBytes is the size of the API key at the start of the header of a request.
	apiKeyBytes = 2
	// failBound is how long a test waits for an event before it fails: it bounds a failure, it asserts no timing.
	failBound = 30 * time.Second
)

// hungLeader is a broker in front of a real one: it passes every request on, the produce requests excepted, which it
// reads and never answers. The flush of a producer that talks to it is held until the test lets go of the connections.
type hungLeader struct {
	// reached is told of each produce request read, with the number of the connection it came on.
	reached  chan int
	listener net.Listener
	upstream string
	conns    []net.Conn
	// held are the produce requests that the broker read and keeps until [hungLeader.acknowledge].
	held []heldRequest
	// accepted counts the connections taken.
	accepted int
	// produced counts the produce requests read.
	produced atomic.Int64
	// released is set when the broker lets go of the connections, before it closes them.
	released atomic.Bool
	wg       sync.WaitGroup
	mu       sync.Mutex
}

// heldRequest is a produce request that the broker keeps, with the connection to the real broker it goes on.
type heldRequest struct {
	onward net.Conn
	frame  []byte
}

// awaitConn waits for the next connection number on the channel, or fails the test with the message when none comes
// within failBound.
func awaitConn(tb testing.TB, ch <-chan int, what string) {
	tb.Helper()

	select {
	case <-ch:
	case <-time.After(failBound):
		require.FailNow(tb, "no event within the bound", what)
	}
}

// awaitErr takes the next error of the channel, or fails the test with the message when none comes within failBound.
func awaitErr(tb testing.TB, ch <-chan error, what string) error {
	tb.Helper()

	select {
	case value := <-ch:
		return value
	case <-time.After(failBound):
		require.FailNow(tb, "no event within the bound", what)

		return nil
	}
}

func newHungLeader(tb testing.TB) *hungLeader {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	leader := &hungLeader{listener: listener, reached: make(chan int, 16)}

	tb.Cleanup(leader.stop)

	return leader
}

// serve starts to take connections and passes the requests that are not produce requests to the broker at upstream.
func (h *hungLeader) serve(upstream string) {
	h.upstream = upstream

	h.wg.Add(1)

	go h.accept()
}

func (h *hungLeader) accept() {
	defer h.wg.Done()

	for {
		conn, err := h.listener.Accept()
		if err != nil {
			return
		}

		onward, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", h.upstream)
		if err != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()

			continue
		}

		h.mu.Lock()
		h.conns = append(h.conns, conn, onward)
		h.accepted++
		number := h.accepted
		h.mu.Unlock()

		h.wg.Add(2)

		go func() {
			defer h.wg.Done()

			//nolint:errcheck // best-effort body read/copy in test fake
			_, _ = io.Copy(conn, onward)
		}()

		go h.read(conn, onward, number)
	}
}

// read takes the requests of a connection, one frame at a time: the produce requests are held, the others go on.
func (h *hungLeader) read(conn, onward net.Conn, number int) {
	defer h.wg.Done()

	for {
		var length [frameLengthBytes]byte

		_, err := io.ReadFull(conn, length[:])
		if err != nil {
			return
		}

		frame := make([]byte, binary.BigEndian.Uint32(length[:]))

		_, err = io.ReadFull(conn, frame)
		if err != nil {
			return
		}

		if len(frame) >= apiKeyBytes && binary.BigEndian.Uint16(frame) == apiKeyProduce {
			h.produced.Add(1)

			h.mu.Lock()
			h.held = append(h.held, heldRequest{onward: onward, frame: append(length[:], frame...)})
			h.mu.Unlock()

			h.reached <- number

			continue
		}

		_, err = onward.Write(append(length[:], frame...))
		if err != nil {
			return
		}
	}
}

// acknowledge passes the held produce requests on to the real broker: its answers reach the producer, and the sends
// that wait for them end with success.
func (h *hungLeader) acknowledge(tb testing.TB) {
	tb.Helper()

	h.mu.Lock()
	defer h.mu.Unlock()

	for _, req := range h.held {
		_, err := req.onward.Write(req.frame)
		require.NoError(tb, err)
	}

	h.held = nil
}

// release closes the connections that are open: the sends that wait on them fail.
func (h *hungLeader) release() {
	h.released.Store(true)

	h.mu.Lock()
	defer h.mu.Unlock()

	for _, conn := range h.conns {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = conn.Close()
	}

	h.conns = nil
}

func (h *hungLeader) stop() {
	//nolint:errcheck // best-effort cleanup in test teardown
	_ = h.listener.Close()

	h.release()
	h.wg.Wait()
}

// hungProducerConfig is a producer that does not retry, so that a send ends as soon as its connection does.
func hungProducerConfig() *sarama.Config {
	cfg := producerConfig(&recorder{})
	cfg.Producer.Retry.Max = 0
	cfg.Producer.Return.Errors = true

	return cfg
}

// bootstrapPointingTo is a broker that serves the metadata of a topic whose leader is the given address.
func bootstrapPointingTo(tb testing.TB, leader string) *sarama.MockBroker {
	tb.Helper()

	mock := sarama.NewMockBroker(tb, 1)
	tb.Cleanup(mock.Close)
	mock.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(tb).SetApiKeys([]sarama.ApiVersionsResponseKey{
			{ApiKey: apiKeyProduce, MinVersion: 0, MaxVersion: 7},
			{ApiKey: apiKeyMetadata, MinVersion: 0, MaxVersion: 7},
		}),
		"MetadataRequest": sarama.NewMockMetadataResponse(tb).
			SetBroker(mock.Addr(), mock.BrokerID()).
			SetBroker(leader, hungLeaderID).
			SetLeader(mockTopic, 0, hungLeaderID),
		"ProduceRequest": sarama.NewMockProduceResponse(tb).SetError(mockTopic, 0, sarama.ErrNoError),
	})

	return mock
}

func oneEvent() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{&exporter.FeatureEvent{
		Kind: fixtures.KindFeature, UserKey: abcdef, ContextKind: "", CreationDate: 0, Key: "", Variation: "",
		Value: nil, Default: false, Version: "", Source: "", Metadata: nil,
	}}
}

// A broker that holds the produce request must not hold the flush: Export returns the error of its context when the
// context ends, and a flush whose context has ended sends nothing.
func TestExporter_Export_FlushDeadline(t *testing.T) {
	t.Parallel()

	leader := newHungLeader(t)
	bootstrap := bootstrapPointingTo(t, leader.listener.Addr().String())
	leader.serve(bootstrap.Addr())

	exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
		Topic: mockTopic, Addresses: []string{bootstrap.Addr()}, Config: hungProducerConfig(),
	}}

	// the first flush is held by the broker and ends with its context
	first, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()

	firstErr := make(chan error, 1)

	go func() { firstErr <- exp.Export(first, oneEvent()) }()

	awaitConn(t, leader.reached, "the first produce request")
	cancelFirst()

	require.ErrorIs(t, awaitErr(t, firstErr, "the end of the first Export"), context.Canceled)
	assert.Equal(t, int64(1), leader.produced.Load(), "the broker was asked once")

	// a flush with an ended context sends nothing
	second, cancelSecond := context.WithCancel(t.Context())
	cancelSecond()

	require.ErrorIs(t, exp.Export(second, oneEvent()), context.Canceled)
	assert.Equal(t, int64(1), leader.produced.Load(), "no second send for an ended context")

	// the broker lets go; Close returns: the send it waits for ends with the connection
	leader.release()
	require.NoError(t, exp.Close())
}

// Close, called while the abandoned send still runs, returns only after it: no goroutine of a send outlives it.
func TestExporter_Close_WaitsForTheAbandonedSend(t *testing.T) {
	t.Parallel()

	leader := newHungLeader(t)
	bootstrap := bootstrapPointingTo(t, leader.listener.Addr().String())
	leader.serve(bootstrap.Addr())

	exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
		Topic: mockTopic, Addresses: []string{bootstrap.Addr()}, Config: hungProducerConfig(),
	}}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	exportErr := make(chan error, 1)

	go func() { exportErr <- exp.Export(ctx, oneEvent()) }()

	awaitConn(t, leader.reached, "the produce request")
	cancel()

	require.ErrorIs(t, awaitErr(t, exportErr, "the end of Export"), context.Canceled)

	closed := make(chan error, 1)

	go func() { closed <- exp.Close() }()

	// the broker lets go of the connections: the send ends and Close with it
	leader.release()

	require.NoError(t, awaitErr(t, closed, "the end of Close"))
	assert.True(t, leader.released.Load(), "Close returned after the broker let go")
}
