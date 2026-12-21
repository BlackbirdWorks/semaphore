package fleet_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"sync"
	"testing"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	// kafkaTopic is the topic of the Kafka exporter, pubsubProject and pubsubTopic the project and topic of the
	// Pub/Sub exporter.
	kafkaTopic    = "fleet-events"
	pubsubProject = "fleet-project"
	pubsubTopic   = "fleet-events"
	// kafka API keys the mock broker answers: produce and metadata.
	kafkaProduceKey  = 0
	kafkaMetadataKey = 3
	kafkaMaxVersion  = 7
	// pubsubEmulatorEnv is the variable the Pub/Sub client reads to talk to an emulator, without credentials.
	pubsubEmulatorEnv = "PUBSUB_EMULATOR_HOST"
	// kafkaVersion is the protocol version of the producer of the relay; the mock broker speaks it.
	kafkaVersion = "2.0.0"
)

// kafkaEvent matches an event as the Kafka exporter writes it: the JSON of the feature event, in the field order of its
// struct, is in the value of a message of the produce request.
var kafkaEvent = regexp.MustCompile(`"userKey":"([^"]*)","creationDate":\d+,"key":"([^"]*)"`)

// tap is a TCP proxy that keeps what the clients send to the broker: the bytes of the produce requests carry the
// messages, which a mock broker does not give back.
type tap struct {
	listener net.Listener
	upstream string
	conns    []net.Conn
	records  []*record
	wg       sync.WaitGroup
	// mu guards conns and records only: it is never held across a write to the network
	mu sync.Mutex
}

// record is what one client connection sent; its lock guards the buffer only and is never held across a write.
type record struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// forwardWriter records what it is given and forwards it to the broker; a write that the broker side refuses is taken
// out of the record again, so that the record holds only forwarded requests. The lock of the record is held for the
// edits of the buffer, not for the write: a broker that stops reading blocks this connection only. The writes of one
// connection are serial (io.Copy), so the length that the failed write cuts back to is still the end of its data.
type forwardWriter struct {
	rec    *record
	server io.Writer
}

func newTap(t *testing.T, upstream string) *tap {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	proxy := &tap{listener: listener, upstream: upstream}
	ctx := t.Context()

	proxy.wg.Go(func() { proxy.accept(ctx) })

	return proxy
}

func (p *tap) accept(ctx context.Context) {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}

		server, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.upstream)
		if err != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = client.Close()

			return
		}

		sent := &record{}

		p.mu.Lock()
		p.conns = append(p.conns, client, server)
		p.records = append(p.records, sent)
		p.mu.Unlock()

		p.wg.Go(func() {
			// the tap records a request before the broker sees it: a broker that has answered a request (the relay then
			// counts it as sent) has no request that events() cannot read yet. A request that could not be forwarded is
			// taken back, so that events() holds only what reached the broker
			//nolint:errcheck // best-effort proxy copy in test helper
			_, _ = io.Copy(&forwardWriter{rec: sent, server: server}, client)
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = server.Close()
		})
		p.wg.Go(func() {
			//nolint:errcheck // best-effort proxy copy in test helper
			_, _ = io.Copy(client, server)
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = client.Close()
		})
	}
}

func (w *forwardWriter) Write(data []byte) (int, error) {
	w.rec.mu.Lock()
	before := w.rec.buf.Len()
	_, _ = w.rec.buf.Write(data)
	w.rec.mu.Unlock()

	sent, err := w.server.Write(data)
	if err != nil {
		w.rec.mu.Lock()
		w.rec.buf.Truncate(before + sent)
		w.rec.mu.Unlock()

		return sent, fmt.Errorf("forward: %w", err)
	}

	return sent, nil
}

// close ends the proxy and its connections.
func (p *tap) close() {
	//nolint:errcheck // best-effort cleanup in test teardown
	_ = p.listener.Close()

	p.mu.Lock()
	conns := slices.Clone(p.conns)
	p.mu.Unlock()

	for _, conn := range conns {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = conn.Close()
	}

	p.wg.Wait()
}

// events returns the events of the messages the clients sent, as "flag|user", one for each message sent.
func (p *tap) events() []string {
	p.mu.Lock()
	records := slices.Clone(p.records)
	p.mu.Unlock()

	out := []string{}

	for _, rec := range records {
		rec.mu.Lock()
		data := bytes.Clone(rec.buf.Bytes())
		rec.mu.Unlock()

		for _, match := range kafkaEvent.FindAllSubmatch(data, -1) {
			out = append(out, string(match[2])+"|"+string(match[1]))
		}
	}

	return out
}

// kafkaSink is the Kafka exporter on a mock broker that speaks the protocol of Kafka (the broker of the tests of the
// exporter). The mock keeps no messages, so a proxy in front of it keeps the bytes of the produce requests, and the
// events are read from them: one match for each message the relay sent, so a message sent twice is read twice.
func kafkaSink(t *testing.T) *eventSink {
	t.Helper()

	broker := sarama.NewMockBroker(t, 1)
	proxy := newTap(t, broker.Addr())

	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t).SetApiKeys([]sarama.ApiVersionsResponseKey{
			{ApiKey: kafkaProduceKey, MinVersion: 0, MaxVersion: kafkaMaxVersion},
			{ApiKey: kafkaMetadataKey, MinVersion: 0, MaxVersion: kafkaMaxVersion},
		}),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(proxy.listener.Addr().String(), broker.BrokerID()).
			SetLeader(kafkaTopic, 0, broker.BrokerID()),
		"ProduceRequest": sarama.NewMockProduceResponse(t).SetError(kafkaTopic, 0, sarama.ErrNoError),
	})

	return &eventSink{
		section: "{kind: kafka, kafka: {topic: " + kafkaTopic + ", addresses: [\"" + proxy.listener.Addr().String() +
			"\"], version: \"" + kafkaVersion + "\"}, flushInterval: 1h, maxEventInMemory: 64}",
		read: func(*testing.T) []string { return proxy.events() },
		release: func() {
			proxy.close()
			broker.Close()
		},
	}
}

// pubsubSink is the Pub/Sub exporter on the in-memory server of the Pub/Sub client library (the one the tests of the
// exporter use), which speaks gRPC and keeps every message with the identifier it gave it. The client of the relay
// finds it through the variable of the emulator, which is why the tests that use it do not run in parallel.
func pubsubSink(t *testing.T) *eventSink {
	t.Helper()

	srv := pstest.NewServer()

	conn, err := grpc.NewClient(srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	admin, err := pubsub.NewClient(t.Context(), pubsubProject, option.WithGRPCConn(conn))
	require.NoError(t, err)

	_, err = admin.TopicAdminClient.CreateTopic(t.Context(), &pubsubpb.Topic{
		Name: "projects/" + pubsubProject + "/topics/" + pubsubTopic,
	})
	require.NoError(t, err)
	require.NoError(t, admin.Close())

	t.Setenv(pubsubEmulatorEnv, srv.Addr)

	return &eventSink{
		section: "{kind: pubsub, projectId: " + pubsubProject + ", topic: " + pubsubTopic +
			", flushInterval: 1h, maxEventInMemory: 64}",
		read: func(t *testing.T) []string {
			t.Helper()

			messages := srv.Messages()
			out := make([]string, 0, len(messages))
			seen := map[string]struct{}{}

			for _, msg := range messages {
				// the server hands out one identifier for each message it stored: a message that a queue delivers
				// twice has the same identifier, one that the relay published twice has two
				if _, dup := seen[msg.ID]; dup {
					continue
				}

				seen[msg.ID] = struct{}{}

				out = append(out, eventIDs(t, bytes.NewReader(msg.Data))...)
			}

			return out
		},
		//nolint:errcheck // best-effort cleanup in test teardown
		release: func() { _ = srv.Close() },
	}
}

// TestE2E_FleetEvents_KafkaExporter runs the accounting on the Kafka exporter, on a mock broker.
func TestE2E_FleetEvents_KafkaExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, kafkaSink(t))
}

// TestE2E_FleetEvents_PubSubExporter runs the accounting on the Pub/Sub exporter, on the in-memory server.
func TestE2E_FleetEvents_PubSubExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, pubsubSink(t))
}
