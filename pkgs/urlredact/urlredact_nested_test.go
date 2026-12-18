package urlredact_test

import (
	"fmt"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// An outer url.Error that wraps a parse url.Error (a proxy URL that does not parse) must not print what the parse cause
// quotes of the raw input.
func TestRedactURLError_NestedParseError(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("U0VDUkVUTUFSS0VSLXBhc3M=")
	_, parseErr := url.Parse("https://user:" + secret)
	require.Error(t, parseErr)
	require.Contains(t, parseErr.Error(), secret, "the setup must quote the secret")

	tests := []struct {
		name     string
		err      error
		hostOnly bool
	}{
		{name: "direct", err: &url.Error{Op: get, URL: "https://h.example/a", Err: parseErr}},
		{name: "wrapped inside the cause", err: &url.Error{
			Op: get, URL: "https://h.example/a", Err: fmt.Errorf("proxy: %w", parseErr),
		}},
		{name: "wrapped outside", err: fmt.Errorf("call: %w", &url.Error{
			Op: post, URL: "https://h.example/a", Err: parseErr,
		})},
		{name: "secret path", hostOnly: true, err: &url.Error{Op: get, URL: "https://h.example/a", Err: parseErr}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got error
			if tt.hostOnly {
				got = urlredact.RedactSecretPathError(tt.err)
			} else {
				got = urlredact.RedactURLError(tt.err)
			}

			assert.NotContains(t, got.Error(), secret)
			assert.Contains(t, got.Error(), "h.example")
		})
	}
}
