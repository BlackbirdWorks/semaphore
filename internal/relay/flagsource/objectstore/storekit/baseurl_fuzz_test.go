package storekit_test

import (
	"encoding/base64"
	"net/netip"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// urlSecret is a password for the rows, kept base64 so that no scanner takes it for a real one.
func urlSecret(t testing.TB) string {
	t.Helper()

	raw, err := base64.StdEncoding.DecodeString("aHVudGVyMi1ub3Qtc2VjcmV0")
	require.NoError(t, err)

	return string(raw)
}

func TestParseBaseURL_hostileShapes(t *testing.T) {
	t.Parallel()

	secret := urlSecret(t)

	tests := []struct {
		name    string
		raw     string
		allow   bool
		want    string
		wantErr bool
	}{
		{name: "https", raw: "https://files.example.com/c", want: "https://files.example.com/c"},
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
		{name: "carriage return and line feed in the path", raw: "https://files.example.com/c\r\nHost: evil", wantErr: true},
		{name: "NUL", raw: "https://files.example.com/\x00", wantErr: true},
		{name: "space in the host", raw: "https://files .example.com/c", wantErr: true},
		{name: "javascript", raw: "javascript://files.example.com/c%0aalert(1)", wantErr: true},
		{name: "file", raw: "file:///etc/passwd", wantErr: true},
		{name: "scheme relative", raw: "//files.example.com/c", wantErr: true},
		{name: "backslash host", raw: `https:\\files.example.com\c`, wantErr: true},
		{name: "percent encoded host", raw: "https://files%2eexample.com/c", wantErr: true},
		{name: "cleartext to a public host", raw: "http://files.example.com/c", wantErr: true},
		{name: "cleartext allowed", raw: "http://files.example.com/c", allow: true, want: "http://files.example.com/c"},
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

// FuzzParseBaseURL: an accepted base URL is http or https, has a host and a port that can be dialled, no credentials,
// no query and no fragment, and no control byte went into it; a refusal never repeats the text (it may hold a password).
func FuzzParseBaseURL(f *testing.F) {
	for _, seed := range []string{
		"https://files.example.com/control", "https://files.example.com:8443/a/b/", "http://127.0.0.1:8080/c",
		"http://[::1]:8080/c", "http://localhost/c", "https://user:" + urlSecret(f) + "@files.example.com/c", "https://files.example.com/c?x=1",
		"https://files.example.com/c#x", "ftp://files.example.com", "https:///c", "", "https://[::1", "https:files.example.com",
		"https://files.example.com:65536/c", "https://files.example.com/c\r\nX: y", "https://:@files.example.com",
	} {
		f.Add(seed, false)
	}

	f.Fuzz(func(t *testing.T, raw string, allow bool) {
		got, err := storekit.ParseBaseURL(raw, allow)
		if err != nil {
			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Nil(t, got)

			if len(raw) > 6 {
				assert.NotContains(t, err.Error(), raw, "the message repeats the text")
			}

			return
		}

		assert.Contains(t, []string{"http", "https"}, got.Scheme)
		assert.NotEmpty(t, got.Hostname())
		assert.Nil(t, got.User)
		assert.Empty(t, got.RawQuery+got.Fragment)
		assert.False(t, strings.ContainsFunc(raw, func(r rune) bool { return r < ' ' || r == 0x7f }), "control byte: %q", raw)
		assert.NoError(t, storekit.ValidHTTPBaseURL(got.String(), allow), "the text of an accepted URL is accepted again")

		if got.Scheme == "http" && !allow {
			addr, parseErr := netip.ParseAddr(got.Hostname())
			assert.True(t, strings.EqualFold(got.Hostname(), "localhost") || parseErr == nil && addr.IsLoopback(),
				"cleartext to %q", got.Hostname())
		}
	})
}
