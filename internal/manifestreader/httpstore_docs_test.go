package manifestreader_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// shortDuration writes a duration the way the page does: 20s, 5m.
func shortDuration(d time.Duration) string {
	if d%time.Minute == 0 {
		return strconv.Itoa(int(d/time.Minute)) + "m"
	}

	return strconv.Itoa(int(d/time.Second)) + "s"
}

// TestHTTPStoreDocsStateTheDefaultsAndLimits: every default and limit of the code is written on the page.
func TestHTTPStoreDocsStateTheDefaultsAndLimits(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "concepts", "control-plane-http-store.md"))
	require.NoError(t, err)

	tests := []struct {
		name string
		want string
	}{
		{
			name: "connect timeout",
			want: "| `timeouts.connect` | `" + shortDuration(manifestreader.DefaultHTTPConnectTimeout) + "` |",
		},
		{
			name: "header timeout",
			want: "| `timeouts.responseHeader` | `" + shortDuration(manifestreader.DefaultHTTPHeaderTimeout) + "` |",
		},
		{
			name: "request timeout",
			want: "| `timeouts.request` | `" + shortDuration(manifestreader.DefaultHTTPRequestTimeout) + "` |",
		},
		{
			name: "redirects",
			want: "| `maxRedirects` | `" + strconv.Itoa(manifestreader.DefaultHTTPMaxRedirects) + "` |",
		},
		{name: "most redirects", want: "from `0` (none) to `" + strconv.Itoa(manifestreader.MaxHTTPRedirects) + "`"},
		{name: "key length", want: "longer than `" + strconv.Itoa(manifestreader.MaxHTTPKeyBytes) + "` bytes"},
		{name: "Retry-After bound", want: "at most `" + shortDuration(manifestreader.MaxHTTPRetryAfter) + "`"},
		{name: "timeout bound", want: "Each timeout is at most `" + shortDuration(manifestreader.MaxHTTPTimeout) + "`"},
		{name: "minimum TLS version", want: "| `tls.minVersion` | `1.2` |"},
		{name: "cleartext", want: "| `allowCleartext` | `false` |"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, string(page), tt.want)
		})
	}
}
