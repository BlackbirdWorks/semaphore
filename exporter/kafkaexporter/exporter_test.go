package kafkaexporter_test

import (
	"context"
	"encoding/json/v2"
	"log/slog"
	"sync"
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	abcdef    = "ABCDEF"
	mockTopic = "mockTopic"
	// deadAddress is a port nobody listens on.
	deadAddress = "127.0.0.1:1"
	// the numbers of the API keys of the protocol of Kafka that a producer uses.
	apiKeyProduce  = 0
	apiKeyMetadata = 3
)

// unencodableEvent is an event whose JSON encoding fails.
type unencodableEvent struct{ exporter.FeatureEvent }

// sentMessage is what the producer handed to the broker.
type sentMessage struct {
	topic string
	key   string
	value string
}

// recorder is a producer interceptor: it keeps the messages the producer sends to the broker.
type recorder struct {
	messages []sentMessage
	mu       sync.Mutex
}

func (unencodableEvent) MarshalJSON() ([]byte, error) { return nil, assert.AnError }

func (r *recorder) OnSend(msg *sarama.ProducerMessage) {
	//nolint:errcheck // controlled fixture event formatting in test
	key, _ := msg.Key.Encode()
	//nolint:errcheck // controlled fixture event formatting in test
	value, _ := msg.Value.Encode()

	r.mu.Lock()
	defer r.mu.Unlock()

	r.messages = append(r.messages, sentMessage{topic: msg.Topic, key: string(key), value: string(value)})
}

func (r *recorder) sent() []sentMessage {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]sentMessage(nil), r.messages...)
}

// broker is a Kafka broker that knows one topic of one partition; produceErr is what it answers to a produce request.
func broker(tb testing.TB, produceErr sarama.KError) *sarama.MockBroker {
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
			SetLeader(mockTopic, 0, mock.BrokerID()),
		"ProduceRequest": sarama.NewMockProduceResponse(tb).SetError(mockTopic, 0, produceErr),
	})

	return mock
}

// producerConfig is a producer that fails at once instead of retrying, and reports to the recorder.
func producerConfig(rec *recorder) *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_0_0_0
	cfg.Producer.Return.Successes = true
	cfg.Producer.Retry.Max = 0
	cfg.Metadata.Retry.Max = 0
	cfg.Producer.Interceptors = []sarama.ProducerInterceptor{rec}

	return cfg
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	exp := kafkaexporter.Exporter{}
	assert.False(t, exp.IsBulk(), "the exporter is not a bulk exporter")
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{
		&exporter.FeatureEvent{
			Kind: fixtures.KindFeature, ContextKind: fixtures.UserKeyAnonymous, UserKey: fixtures.UserKeyABCD,
			CreationDate: 1617970547, Key: fixtures.UserKeyRandom, Variation: fixtures.VariationDefault, Value: "YO",
			Default:  false,
			Version:  "",
			Source:   "",
			Metadata: nil,
		},
		&exporter.FeatureEvent{
			Kind: fixtures.KindFeature, ContextKind: fixtures.UserKeyAnonymous, UserKey: abcdef,
			CreationDate: 1617970547, Key: fixtures.UserKeyRandom, Variation: fixtures.VariationDefault, Value: "YO",
			Default:  false,
			Version:  "",
			Source:   "",
			Metadata: nil,
		},
	}

	tests := []struct {
		name          string
		format        string
		topic         string
		wantErr       string
		events        []exporter.ExportableEvent
		produceErr    sarama.KError
		dead          bool
		invalidConfig bool
		wantSent      bool
	}{
		{
			name:     "events are sent as JSON messages",
			format:   protocol.FormatJSON,
			topic:    mockTopic,
			events:   events,
			wantSent: true,
		},
		{name: "the format defaults to JSON", format: "", topic: mockTopic, events: events, wantSent: true},
		{
			name: "a broker that cannot be reached", format: protocol.FormatJSON, topic: mockTopic, dead: true,
			events: events, wantErr: "writer: producer: ",
		},
		{
			name: "a broker that refuses the messages", format: protocol.FormatJSON, topic: mockTopic,
			produceErr: sarama.ErrUnknown, events: events, wantErr: "send: ",
		},
		{
			name: "an event that cannot be encoded", format: protocol.FormatJSON, topic: mockTopic,
			events: []exporter.ExportableEvent{&unencodableEvent{}}, wantErr: "format: marshal kafka event",
		},
		{
			name: "an invalid producer configuration", format: protocol.FormatJSON, topic: mockTopic, events: events,
			invalidConfig: true, wantErr: "writer: invalid configuration",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			addr := deadAddress

			if !tt.dead {
				addr = broker(t, tt.produceErr).Addr()
			}

			cfg := producerConfig(rec)
			if tt.invalidConfig {
				cfg.Net.MaxOpenRequests = 0
			}

			exp := &kafkaexporter.Exporter{
				Format:   tt.format,
				Settings: kafkaexporter.Settings{Topic: tt.topic, Addresses: []string{addr}, Config: cfg},
			}

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			err := exp.Export(logctx.With(context.Background(), slog.Default()), tt.events)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			var want []sentMessage

			for _, event := range tt.events {
				body, marshalErr := json.Marshal(event, jsonkit.Wire())
				require.NoError(t, marshalErr)

				want = append(want, sentMessage{topic: tt.topic, key: event.GetUserKey(), value: string(body)})
			}

			assert.Equal(t, want, rec.sent())
		})
	}
}

// With no configuration of the producer the exporter builds a sensible default one.
func TestExporter_Export_defaultConfig(t *testing.T) {
	t.Parallel()

	mock := broker(t, sarama.ErrNoError)
	exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
		Topic:     mockTopic,
		Addresses: []string{mock.Addr()},
		Config:    nil,
	}}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	require.NoError(
		t,
		exp.Export(
			logctx.With(context.Background(), slog.Default()),
			[]exporter.ExportableEvent{&exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				UserKey:      abcdef,
				ContextKind:  "",
				CreationDate: 0,
				Key:          "",
				Variation:    "",
				Value:        nil,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			}},
		),
	)

	produced := 0

	for _, call := range mock.History() {
		if _, ok := call.Request.(*sarama.ProduceRequest); ok {
			produced++
		}
	}

	assert.Equal(t, 1, produced)
}

func TestExporter_Close(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		export bool
		calls  int
	}{
		{name: "a producer is closed once", export: true, calls: 2},
		{name: "an exporter that never exported has nothing to close", export: false, calls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
				Topic: mockTopic, Addresses: []string{broker(t, sarama.ErrNoError).Addr()}, Config: producerConfig(rec),
			}}

			events := []exporter.ExportableEvent{&exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				UserKey:      abcdef,
				ContextKind:  "",
				CreationDate: 0,
				Key:          "",
				Variation:    "",
				Value:        nil,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			}}

			if tt.export {
				require.NoError(t, exp.Export(logctx.With(context.Background(), slog.Default()), events))
			}

			errs := make([]error, 0, tt.calls)
			for range tt.calls {
				errs = append(errs, exp.Close())
			}

			assert.Equal(t, make([]error, tt.calls), errs)

			if tt.export {
				// a closed exporter sends nothing any more
				require.ErrorIs(
					t,
					exp.Export(logctx.With(context.Background(), slog.Default()), events),
					kafkaexporter.ErrClosed,
				)
				assert.Len(t, rec.sent(), 1)
			}
		})
	}
}
