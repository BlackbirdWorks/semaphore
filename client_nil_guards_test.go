package semaphore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// An evaluation without a context records its event like one with an empty context, and does not panic.
func TestVariationWithoutContextRecordsItsEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call func(client *semaphore.Client) error
		name string
	}{
		{name: "bool", call: func(c *semaphore.Client) error {
			_, err := c.BoolVariation(fixtures.FlagKeyTest, nil, false)

			return err
		}},
		{name: "bool details", call: func(c *semaphore.Client) error {
			_, err := c.BoolVariationDetails(fixtures.FlagKeyTest, nil, false)

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &queueTestExporter{bulk: true}
			client, err := semaphore.New(&semaphore.Config{
				PollingInterval: time.Hour,
				Retriever:       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				DataExporters:   []semaphore.DataExporter{{Exporter: exp, FlushInterval: time.Hour}},
			})
			require.NoError(t, err)

			assert.NotPanics(t, func() { _ = tt.call(client) })

			client.Close()
			assert.Equal(t, int64(1), exp.events.Load())
		})
	}
}

// The reads of the flags in the cache of a client that is not there answer with an error, as the other entry points do.
func TestFlagsFromCacheOnANilClient(t *testing.T) {
	t.Parallel()

	var client *semaphore.Client

	tests := []struct {
		call func() error
		name string
	}{
		{name: "read only", call: func() error {
			_, err := client.FlagsFromCacheReadOnly()

			return err
		}},
		{name: "with context", call: func() error {
			_, err := client.FlagsFromCacheWithContext(t.Context())

			return err
		}},
		{name: "copy", call: func() error {
			_, err := client.FlagsFromCache()

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var err error

			require.NotPanics(t, func() { err = tt.call() })
			require.Error(t, err)
		})
	}
}
