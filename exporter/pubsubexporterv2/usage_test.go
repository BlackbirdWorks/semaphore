package pubsubexporterv2_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter/pubsubexporterv2"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	const (
		projectID = "fake-project"
		topic     = "fake-topic"
	)

	server := newTestServer(t.Context(), t, projectID, topic)
	exp := &pubsubexporterv2.Exporter{
		ProjectID: projectID, Topic: topic, Options: []option.ClientOption{option.WithGRPCConn(dial(t, server))},
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

	messages := server.Messages()
	got := make([]string, 0, len(messages))

	for _, message := range messages {
		got = append(got, string(message.Data))
	}

	assert.ElementsMatch(t, []string{usagefixture.JSONFirst(), usagefixture.JSONSecond()}, got)
}
