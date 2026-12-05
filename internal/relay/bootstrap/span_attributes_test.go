package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// The span attributes of the tracing section: read as written, and each entry that can not go on a span is refused
// with its place and its name, whatever the case of the name.
func TestTracingSpanAttributes(t *testing.T) {
	t.Parallel()

	const base = "version: 2\nconnections:\n  c: {type: file, path: /x}\nflagSets:\n  sources: [{connection: c}]\n"

	section := func(body string) string {
		return base + "observability:\n  tracing:\n    spanAttributes:\n" + body
	}

	tests := []struct {
		name    string
		doc     string
		wantErr string
		want    spanattr.AttributeLists
	}{
		{name: "not set", doc: base},
		{
			name: "both lists",
			doc:  section("      requestHeaders: [x-tenant-id, X-Client-Name]\n      flagMetadata: [team, owner]\n"),
			want: spanattr.AttributeLists{
				RequestHeaders: []string{"x-tenant-id", "X-Client-Name"}, FlagMetadata: []string{"team", "owner"},
			},
		},
		{
			name:    "authorization",
			doc:     section("      requestHeaders: [x-a, AUTHORIZATION]\n"),
			wantErr: `requestHeaders[1] (line 9): invalid value: "AUTHORIZATION": header is refused, it carries credentials`,
		},
		{
			name:    "the API key header",
			doc:     section("      requestHeaders: [X-Api-Key]\n"),
			wantErr: `"X-Api-Key": header is refused, it carries credentials`,
		},
		{
			name:    "cookie",
			doc:     section("      requestHeaders: [Cookie]\n"),
			wantErr: `"Cookie": header is refused`,
		},
		{
			name:    "set-cookie and proxy-authorization",
			doc:     section("      requestHeaders: [set-cookie, Proxy-Authorization]\n"),
			wantErr: `"Proxy-Authorization": header is refused`,
		},
		{
			name:    "a wildcard",
			doc:     section("      requestHeaders: ['*']\n"),
			wantErr: `"*": not a header name: wildcards are not allowed`,
		},
		{
			name:    "an empty name",
			doc:     section("      requestHeaders: ['']\n"),
			wantErr: `"": not a header name: empty`,
		},
		{
			name:    "not a token",
			doc:     section("      requestHeaders: ['x tenant']\n"),
			wantErr: `"x tenant": not a header name`,
		},
		{
			name:    "an empty metadata key",
			doc:     section("      flagMetadata: [team, '']\n"),
			wantErr: `flagMetadata[1] (line 9): invalid value: "": empty metadata key`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Observability.Tracing.SpanAttributes)
		})
	}
}
