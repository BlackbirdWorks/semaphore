package kafkaexporter_test

import (
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	rec := &recorder{}
	exp := &kafkaexporter.Exporter{
		Settings: kafkaexporter.Settings{
			Topic: mockTopic, Addresses: []string{broker(t, sarama.ErrNoError).Addr()}, Config: producerConfig(rec),
		},
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

	// the key of a message is the flag set, so a consumer partitions the records by it
	assert.Equal(t, []sentMessage{
		{topic: mockTopic, key: "tenant", value: usagefixture.JSONFirst()},
		{topic: mockTopic, key: "other", value: usagefixture.JSONSecond()},
	}, rec.sent())
}
