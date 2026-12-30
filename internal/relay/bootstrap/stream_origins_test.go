package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const originsErr = "server.streams.allowedOrigins (line 7): invalid value: entry "

// Each allowed origin is an origin as a browser sends it, or a single star: any other entry could never match and is
// refused at start, with the entry named.
func TestStreams_AllowedOrigins(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		entries string
		wantErr string
		want    []string
	}{
		{
			name:    "a trailing slash",
			entries: `"https://a.example.com/"`,
			wantErr: `1 "https://a.example.com/": no trailing`,
		},
		{
			name:    "a path",
			entries: `"https://a.example.com/app"`,
			wantErr: `1 "https://a.example.com/app": no path`,
		},
		{
			name:    "a query",
			entries: `"https://a.example.com?x=1"`,
			wantErr: `1 "https://a.example.com?x=1": no path`,
		},
		{
			name:    "a fragment",
			entries: `"https://a.example.com#top"`,
			wantErr: `1 "https://a.example.com#top": no path`,
		},
		{
			name:    "a bare host",
			entries: `"a.example.com"`,
			wantErr: `1 "a.example.com": expected scheme://host[:port]`,
		},
		{
			name:    "another scheme",
			entries: `"ftp://a.example.com"`,
			wantErr: `1 "ftp://a.example.com": expected`,
		},
		{
			name:    "no host",
			entries: `"https://"`,
			wantErr: `1 "https://": expected scheme://host[:port]`,
		},
		{
			name:    "a port that is no number",
			entries: `"https://a.example.com:http"`,
			wantErr: `1 "https://a.example.com:http"`,
		},
		{
			name:    "credentials are not echoed",
			entries: `"` + testsecret.Decode("aHR0cHM6Ly91c2VyOnB3QGEuZXhhbXBsZS5jb20=") + `"`,
			wantErr: "1 (not shown): expected",
		},
		{
			name:    "the place of the bad entry",
			entries: `"https://ok.example.com", "https://a.example.com/"`,
			wantErr: `2 "https://a.example.com/"`,
		},
		{name: "an empty entry", entries: `""`, wantErr: `1 "": expected scheme://host[:port]`},
		{
			name:    "a star with a suffix",
			entries: `"*.example.com"`,
			wantErr: `1 "*.example.com": expected`,
		},
		{name: "a single star", entries: `"*"`, want: []string{"*"}},
		{
			name:    "case, a port and a literal IPv6 address",
			entries: `"HTTPS://App.Example.com:8443", "http://[::1]:8080", "http://localhost"`,
			want:    []string{"HTTPS://App.Example.com:8443", "http://[::1]:8080", "http://localhost"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := settingsBase + "server:\n  streams: {websocket: {enabled: true}, allowedOrigins: [" + tt.entries + "]}\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, originsErr+tt.wantErr)
				assert.NotContains(t, err.Error(), "pw@")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Server.Streams.AllowedOrigins)
		})
	}
}
