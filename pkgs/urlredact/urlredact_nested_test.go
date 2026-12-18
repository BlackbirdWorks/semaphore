package urlredact_test

import (
	"fmt"
	"io"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// An outer [url.Error] that wraps a parse [url.Error] (a proxy URL that does not parse) must not print what the parse
// cause quotes of the raw input.
func TestRedactURLError_NestedParseError(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("U0VDUkVUTUFSS0VSLXBhc3M=")
	_, parseErr := url.Parse("https://user:" + secret)
	require.Error(t, parseErr)
	require.Contains(t, parseErr.Error(), secret, "the setup must quote the secret")

	tests := []struct {
		err      error
		name     string
		hostOnly bool
	}{
		{name: "direct", err: &url.Error{Op: get, URL: plainURL, Err: parseErr}},
		{name: "wrapped inside the cause", err: &url.Error{
			Op: get, URL: plainURL, Err: fmt.Errorf("proxy: %w", parseErr),
		}},
		{name: "wrapped outside", err: fmt.Errorf("call: %w", &url.Error{
			Op: post, URL: plainURL, Err: parseErr,
		})},
		{name: "secret path", hostOnly: true, err: &url.Error{Op: get, URL: plainURL, Err: parseErr}},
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

// An outer [url.Error] that wraps another one (not a parse error) keeps the safe nodes in the chain (io.EOF), prints
// the reduced text, and holds a redacted copy of the inner one: the original carries a URL with a secret, so it is not
// reachable (this reverses the row of an earlier round that expected [errors.Is] to find it).
func TestRedactURLError_NestedErrorIsReplacedByACopy(t *testing.T) {
	t.Parallel()

	marker := testsecret.Decode("U0VDUkVUTUFSS0VSLXNpZw==")
	inner := &url.Error{Op: get, URL: "https://h.example/a?sig=" + marker, Err: io.EOF}

	tests := []struct {
		err  error
		name string
	}{
		{name: "direct", err: &url.Error{Op: post, URL: plainURL, Err: inner}},
		{name: "wrapped inside the cause", err: &url.Error{
			Op: post, URL: plainURL, Err: fmt.Errorf("proxy: %w", inner),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := urlredact.RedactURLError(tt.err)

			require.NotErrorIs(t, got, inner)
			require.ErrorIs(t, got, io.EOF)
			assert.NotContains(t, got.Error(), marker)
			assert.NotContains(t, fmt.Sprintf("%v %+v %#v", got, got, got), marker)
		})
	}
}
