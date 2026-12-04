//go:build docker

package connection_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// An S3 connection serves on the emulator with the smallest and the largest value of every range of its client section,
// and with the options of the HTTP transport, the retry mode and the S3 settings that the emulator accepts.
func TestE2E_ClientSection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client map[string]any
		name   string
	}{
		{name: "smallest values", client: map[string]any{
			"requestMinCompressSizeBytes": 0,
			"http": map[string]any{
				"maxIdleConns": 0, "maxIdleConnsPerHost": 0, "maxConnsPerHost": 0, "idleConnTimeout": "0s",
				"tlsHandshakeTimeout": "0s", "expectContinueTimeout": "0s", "readBufferSize": 0, "writeBufferSize": 0,
			},
		}},
		{name: "largest values", client: map[string]any{
			"requestMinCompressSizeBytes": 10485760, "retryMode": "adaptive",
			"http": map[string]any{
				"maxIdleConns": 1024, "maxIdleConnsPerHost": 1024, "maxConnsPerHost": 1024, "idleConnTimeout": "24h",
				"tlsHandshakeTimeout": "1m", "expectContinueTimeout": "1m", "readBufferSize": 1048576,
				"writeBufferSize": 1048576,
			},
		}},
		{name: "switches", client: map[string]any{
			"disableRequestCompression": true, "useARNRegion": true, "disableMultiRegionAccessPoints": true,
			"http": map[string]any{"disableKeepAlives": true, "forceAttemptHTTP2": false},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := gopherstack.Connect(t)
			bucket := gopherstack.UniqueName(t, "client")
			spec := s3Conn(srv.Endpoint, bucket, gopherstack.AccessKey)
			spec.Client = tt.client

			fac := connection.New()
			require.NoError(t, fac.Set("c", spec))

			cli, err := fac.S3(t.Context(), "c")
			require.NoError(t, err)

			createBucket(t, cli, bucket)
			putObject(t, cli, bucket, "k", "value")
			assert.Equal(t, "value", getObject(t, cli, bucket, "k"))
		})
	}
}
