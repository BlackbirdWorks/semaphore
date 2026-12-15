package storekit_test

import (
	"encoding/base64"
	"net/netip"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// urlSecret is a password for the rows, kept base64 so that no scanner takes it for a real one.
func urlSecret(tb testing.TB) string {
	tb.Helper()

	raw, err := base64.StdEncoding.DecodeString("aHVudGVyMi1ub3Qtc2VjcmV0")
	require.NoError(tb, err)

	return string(raw)
}

const (
	publicHTTPS = "https://files.example.com/c"
	publicHTTP  = "http://files.example.com/c"
)

func TestParseBaseURL_hostileShapes(t *testing.T) {
	t.Parallel()

	secret := urlSecret(t)

	tests := []struct {
		name    string
		raw     string
		want    string
		allow   bool
		wantErr bool
	}{
		{name: "https", raw: publicHTTPS, want: publicHTTPS},
		{name: "trailing slash kept", raw: "https://files.example.com/c/", want: "https://files.example.com/c/"},
		{name: "upper case scheme", raw: "HTTPS://files.example.com/c", want: "https://files.example.com/c"},
		{name: "ipv6 literal with a port", raw: "https://[2001:db8::1]:8443/c", want: "https://[2001:db8::1]:8443/c"},
		{name: "highest port", raw: "https://files.example.com:65535/c", want: "https://files.example.com:65535/c"},
		{name: "port past the range", raw: "https://files.example.com:65536/c", wantErr: true},
		{name: "port of twenty digits", raw: "https://files.example.com:99999999999999999999/c", wantErr: true},
		{name: "port zero", raw: "https://files.example.com:0/c", wantErr: true},
		{name: "empty port", raw: "https://files.example.com:/c", want: "https://files.example.com:/c"},
		{name: "password", raw: "https://user:" + secret + "@files.example.com/c", wantErr: true},
		{name: "password and a loopback host", raw: "http://user:" + secret + "@127.0.0.1/c", wantErr: true},
		{name: "empty user and password", raw: "https://:@files.example.com/c", wantErr: true},
		{name: "line feed in the host", raw: "https://files.example.com\n.evil/c", wantErr: true},
		{name: "carriage return and line feed", raw: publicHTTPS + "\r\nHost: evil", wantErr: true},
		{name: "NUL", raw: "https://files.example.com/\x00", wantErr: true},
		{name: "space in the host", raw: "https://files .example.com/c", wantErr: true},
		{name: "javascript", raw: "javascript://files.example.com/c%0aalert(1)", wantErr: true},
		{name: "file", raw: "file:///etc/passwd", wantErr: true},
		{name: "scheme relative", raw: "//files.example.com/c", wantErr: true},
		{name: "backslash host", raw: `https:\\files.example.com\c`, wantErr: true},
		{name: "percent encoded host", raw: "https://files%2eexample.com/c", wantErr: true},
		{name: "cleartext to a public host", raw: publicHTTP, wantErr: true},
		{name: "cleartext allowed", raw: publicHTTP, allow: true, want: publicHTTP},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := storekit.ParseBaseURL(tt.raw, tt.allow)
			if tt.wantErr {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				assert.NotContains(t, err.Error(), secret, "the message never repeats the password")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.String())
		})
	}
}

// baseURLMessages are the refusals of ParseBaseURL: fixed texts, none of them made of the input, so that a password in
// the URL cannot be in the message (the text of an input may be a word of a message, which a substring test would
// take for a leak).
var baseURLMessages = []string{
	objectstore.ErrInvalidConfig.Error() + ": expected an absolute http or https URL",
	objectstore.ErrInvalidConfig.Error() + ": the URL carries credentials: use the headers setting",
	objectstore.ErrInvalidConfig.Error() + ": the port of the URL is not between 1 and 65535",
	objectstore.ErrInvalidConfig.Error() + ": the URL has a query or a fragment",
	objectstore.ErrInvalidConfig.Error() + ": cleartext http is allowed for a loopback host only: use https",
}

// isControl is a byte that no URL of a configuration holds.
func isControl(r rune) bool { return r < ' ' || r == 0x7f }

// FuzzParseBaseURL: an accepted base URL is http or https, has a host and a port that can be dialled, no credentials,
// no query and no fragment, and no control byte went into it; a refusal never repeats the text (a password).
func FuzzParseBaseURL(f *testing.F) {
	for _, seed := range []string{
		"https://files.example.com/control", "https://files.example.com:8443/a/b/", "http://127.0.0.1:8080/c",
		"http://[::1]:8080/c", "http://localhost/c", "https://user:" + urlSecret(f) + "@files.example.com/c",
		"https://files.example.com/c?x=1", "https://files.example.com/c#x", "ftp://files.example.com", "https:///c", "",
		"https://[::1", "https:files.example.com", "https://files.example.com:65536/c",
		"https://files.example.com/c\r\nX: y", "https://:@files.example.com", "invalid", "absolute",
	} {
		f.Add(seed, false)
	}

	f.Fuzz(func(t *testing.T, raw string, allow bool) {
		got, err := storekit.ParseBaseURL(raw, allow)
		if err != nil {
			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Nil(t, got)

			assert.Contains(t, baseURLMessages, err.Error(), "a message of its own: it never carries the text")

			return
		}

		assert.Contains(t, []string{storekit.SchemeHTTP, storekit.SchemeHTTPS}, got.Scheme)
		assert.NotEmpty(t, got.Hostname())
		assert.Nil(t, got.User)
		assert.Empty(t, got.RawQuery+got.Fragment)

		if got.Port() != "" {
			port, portErr := strconv.ParseUint(got.Port(), 10, 16)
			require.NoError(t, portErr, "the port of an accepted URL is a port number")
			assert.NotZero(t, port, "port 0 can not be dialled")
		}

		assert.False(t, strings.ContainsFunc(raw, isControl), "control byte: %q", raw)
		require.NoError(
			t,
			storekit.ValidHTTPBaseURL(got.String(), allow),
			"the text of an accepted URL is accepted again",
		)

		if got.Scheme == storekit.SchemeHTTP && !allow {
			addr, parseErr := netip.ParseAddr(got.Hostname())
			assert.True(t, strings.EqualFold(got.Hostname(), "localhost") || parseErr == nil && addr.IsLoopback(),
				"cleartext to %q", got.Hostname())
		}
	})
}
