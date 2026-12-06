package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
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
		want    bootstrap.SpanAttributes
	}{
		{name: "not set", doc: base},
		{
			name: "both lists",
			doc:  section("      requestHeaders: [x-tenant-id, X-Client-Name]\n      flagMetadata: [team, owner]\n"),
			want: bootstrap.SpanAttributes{
				RequestHeaders: []string{"x-tenant-id", "X-Client-Name"}, FlagMetadata: []string{"team", "owner"},
				RefusedHeaders: nil,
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
			name: "more refused names",
			doc:  section("      requestHeaders: [x-tenant-id]\n      refusedHeaders: [X-Tenant-Secret, x-internal]\n"),
			want: bootstrap.SpanAttributes{
				RequestHeaders: []string{"x-tenant-id"}, FlagMetadata: nil,
				RefusedHeaders: []string{"X-Tenant-Secret", "x-internal"},
			},
		},
		{
			name:    "a built-in credential header",
			doc:     section("      requestHeaders: [X-Auth-Token]\n"),
			wantErr: `"X-Auth-Token": header is refused, it carries credentials`,
		},
		{
			name:    "a header in both lists",
			doc:     section("      requestHeaders: [x-a, X-Tenant]\n      refusedHeaders: [x-tenant]\n"),
			wantErr: `requestHeaders[1] (line 9): invalid value: "X-Tenant": header is refused by the operator`,
		},
		{
			name:    "a refused name that is not a header name",
			doc:     section("      refusedHeaders: ['x y']\n"),
			wantErr: `refusedHeaders[0] (line 9): invalid value: "x y": not a header name`,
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
