package manifestreader_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// TestCloudStoreDocsStateTheDefaultsAndLimits: every default and limit of the code is written on the page.
func TestCloudStoreDocsStateTheDefaultsAndLimits(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "concepts", "control-plane-cloud-stores.md"))
	require.NoError(t, err)

	tests := []struct {
		name string
		want string
	}{
		{
			name: "request timeout",
			want: "| `timeouts.request` | `" + shortDuration(manifestreader.DefaultCloudRequestTimeout) + "` |",
		},
		{name: "timeout bound", want: "at most `" + shortDuration(manifestreader.MaxCloudRequestTimeout) + "`"},
		{name: "key length", want: "at most `" + strconv.Itoa(manifestreader.MaxCloudKeyBytes) + "` bytes"},
		{name: "emulator variable", want: "`STORAGE_EMULATOR_HOST`"},
		{name: "universe variable", want: "`GOOGLE_CLOUD_UNIVERSE_DOMAIN`"},
		{name: "token uri", want: "`token_uri`"},
		{name: "authority host", want: "`AZURE_AUTHORITY_HOST`"},
		{name: "challenge", want: "`WWW-Authenticate`"},
		{name: "Retry-After bound", want: "at most `" + shortDuration(manifestreader.MaxCloudRetryAfter) + "`"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, string(page), tt.want)
		})
	}
}
