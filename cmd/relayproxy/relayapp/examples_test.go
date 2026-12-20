package relayapp_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
)

// docExampleMarker precedes the first yaml block of a documented full example.
const docExampleMarker = "<!-- full-example -->\n```yaml\n"

// The examples of the documentation that carry the full-example marker are bootstrap files: they load with the
// validation of the relay.
func TestDocumentedFullExamplesLoad(t *testing.T) {
	t.Parallel()

	tests := []struct {
		page            string
		wantBucket      string
		wantAccelerator string
		wantPathStyle   bool
		wantMaxStreams  int
	}{
		{
			page:           "docs/userguide/reference/minio-retriever.md",
			wantBucket:     "my-featureflag-bucket",
			wantPathStyle:  true,
			wantMaxStreams: bootstrap.DefaultMaxStreams,
		},
		{
			page: "docs/userguide/reference/event-accelerator.md", wantBucket: "my-flags", wantAccelerator: "events",
			wantMaxStreams: bootstrap.DefaultMaxStreams,
		},
		{page: "docs/userguide/reference/stream-limits.md", wantMaxStreams: 5000},
	}

	secrets := map[string]string{"MINIO_ACCESS_KEY": "a", "MINIO_SECRET_KEY": "b", "SEMAPHORE_ADMIN_KEY": "c"}

	for _, tt := range tests {
		t.Run(tt.page, func(t *testing.T) {
			t.Parallel()

			page, err := os.ReadFile(filepath.Join("..", "..", "..", tt.page))
			require.NoError(t, err)

			_, after, found := strings.Cut(string(page), docExampleMarker)
			require.True(t, found, "the page has a full-example block")

			block, _, found := strings.Cut(after, "```")
			require.True(t, found)

			cfg, err := bootstrap.Parse([]byte(block), nil, bootstrap.LoadOptions{
				LookupEnv: func(name string) (string, bool) {
					v, ok := secrets[name]

					return v, ok
				},
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.NoError(t, err)

			assert.Equal(t, tt.wantMaxStreams, *cfg.Server.Streams.MaxConnections)

			accelerator := cfg.FlagSets.EventAccelerator
			if tt.wantAccelerator == "" {
				assert.Nil(t, accelerator)
			} else {
				require.NotNil(t, accelerator)
				assert.Equal(t, tt.wantAccelerator, accelerator.Connection)
			}

			if tt.wantBucket == "" {
				return
			}

			conn := cfg.Connections["control"]
			require.NotNil(t, conn.S3)
			assert.Equal(t, tt.wantBucket, conn.S3.Bucket)
			assert.Equal(t, tt.wantPathStyle, conn.S3.PathStyle)
		})
	}
}

// Every shipped example loads with the validation of the relay, maps to server settings, and the ones that read local
// files build a core (the relative store path of an example is made absolute, the tests run in another directory).
func TestShippedExamplesStart(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..", "..")
	tests := []struct {
		name     string
		file     string
		store    string
		wantPort int
	}{
		{
			name:     "docker example",
			file:     "internal/relay/testdata/dockerhub-example/bootstrap.yaml",
			store:    "internal/relay/testdata/dockerhub-example/store",
			wantPort: 1031,
		},
		{name: "provider tests relay", file: "openfeature/provider_tests/bootstrap.yaml",
			store: "openfeature/provider_tests/store", wantPort: 1031},
		{name: "provider tests relay with keys", file: "openfeature/provider_tests/bootstrap-authenticated.yaml",
			store: "openfeature/provider_tests/store", wantPort: 1032},
		{
			name:     "complete example of the loader",
			file:     "internal/relay/bootstrap/testdata/bootstrap.yaml",
			wantPort: 1031,
		},
	}

	secrets := map[string]string{
		"DEV_S3_ACCESS_KEY": "a", "SEMAPHORE_ADMIN_KEY": "b", "EVALS_WEBHOOK_URL": "https://example.com/e",
		"EVALS_WEBHOOK_TOKEN": "c", "SLACK_WEBHOOK_URL": "https://hooks.example.com/s",
	}
	load := bootstrap.LoadOptions{
		ReadFile: os.ReadFile,
		LookupEnv: func(name string) (string, bool) {
			v, ok := secrets[name]

			return v, ok
		},
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(root, tt.file)

			cfg, err := bootstrap.Load(&bootstrap.Overrides{Config: path}, load)
			require.NoError(t, err)

			settings, err := corehttp.SettingsFrom(cfg, "test")
			require.NoError(t, err)
			assert.Equal(t, tt.wantPort, settings.Port)

			if tt.store == "" {
				return
			}

			name := "control"
			if cfg.FlagSets != nil {
				name = cfg.FlagSets.Sources[0].Connection
			}

			conn := cfg.Connections[name]
			require.NotNil(t, conn.File)

			conn.File.Path = filepath.Join(root, tt.store)

			core, err := relaycore.New(t.Context(), cfg, &relaycore.Deps{Secrets: load})
			require.NoError(t, err)
			require.NoError(t, core.Shutdown(t.Context()))
		})
	}
}
