package kafkaexporter_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"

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
)

// hungLeader is a broker in front of a real one: it passes every request on, the produce requests excepted, which it
// reads and never answers. The flush of a producer that talks to it is held until the test lets go of the connections.
type hungLeader struct {
	// reached is told of each produce request read.
	reached  chan struct{}
	listener net.Listener
	upstream string
	conns    []net.Conn
	// produced counts the produce requests read.
	produced atomic.Int64
	wg       sync.WaitGroup
	mu       sync.Mutex
}

func newHungLeader(tb testing.TB) *hungLeader {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	leader := &hungLeader{listener: listener, reached: make(chan struct{}, 16)}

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
			_ = conn.Close()

			continue
		}

		h.mu.Lock()
		h.conns = append(h.conns, conn, onward)
		h.mu.Unlock()

		h.wg.Add(2)

		go func() {
			defer h.wg.Done()

			_, _ = io.Copy(conn, onward)
		}()

		go h.read(conn, onward)
	}
}

// read takes the requests of a connection, one frame at a time: the produce requests are held, the others go on.
func (h *hungLeader) read(conn, onward net.Conn) {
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

			h.reached <- struct{}{}

			continue
		}

		_, err = onward.Write(append(length[:], frame...))
		if err != nil {
			return
		}
	}
}

// release closes the connections that are open: the sends that wait on them fail.
func (h *hungLeader) release() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, conn := range h.conns {
		_ = conn.Close()
	}

	h.conns = nil
}

func (h *hungLeader) stop() {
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
// context ends, the next Export does not send while the abandoned send runs (the producer has one send at a time), and
// Close waits for the abandoned send to end.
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

	<-leader.reached
	cancelFirst()

	require.ErrorIs(t, <-firstErr, context.Canceled)
	assert.Equal(t, int64(1), leader.produced.Load(), "the broker was asked once")

	// the next flush waits for the abandoned send, and gives up with its own context: nothing is sent
	second, cancelSecond := context.WithCancel(t.Context())
	cancelSecond()

	require.ErrorIs(t, exp.Export(second, oneEvent()), context.Canceled)
	assert.Equal(t, int64(1), leader.produced.Load(), "no second send while the first one runs")

	// the broker lets go: the abandoned send ends, and only then the next flush sends
	leader.release()

	third, cancelThird := context.WithCancel(t.Context())
	defer cancelThird()

	thirdErr := make(chan error, 1)

	go func() { thirdErr <- exp.Export(third, oneEvent()) }()

	<-leader.reached
	assert.Equal(t, int64(2), leader.produced.Load(), "the flush after the abandoned one sends once")
	cancelThird()

	require.ErrorIs(t, <-thirdErr, context.Canceled)

	// Close returns: the send it waits for ends with the connection
	leader.release()
	require.NoError(t, exp.Close())
}
