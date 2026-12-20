package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// observability.tracing.trustedCaller is off unless the file turns it on, and it is a boolean.
func TestTracing_TrustedCaller(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		doc     string
		wantErr string
		want    bool
	}{
		{name: "left out", doc: "version: 2\n"},
		{name: "disabled", doc: "version: 2\nobservability: {tracing: {trustedCaller: false}}\n"},
		{name: "on", doc: "version: 2\nobservability: {tracing: {trustedCaller: true}}\n", want: true},
		{
			name:    "a string",
			doc:     "version: 2\nobservability: {tracing: {trustedCaller: \"yes\"}}\n",
			wantErr: "observability.tracing.trustedCaller (line 2): invalid value: expected a boolean",
		},
		{
			name:    "the old key is refused",
			doc:     "version: 2\nobservability: {tracing: {trustCaller: true}}\n",
			wantErr: "observability.tracing.trustCaller (line 2): unknown key: \"trustCaller\"",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Observability.Tracing.TrustedCaller)
		})
	}
}

const skipPathsText = "expected a path that starts with /, an entry ending in * is a prefix"

// observability.tracing.skipPaths is empty unless the file lists paths, and each entry starts with a slash.
func TestTracing_SkipPaths(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		doc     string
		wantErr string
		want    []string
	}{
		{name: "nothing listed", doc: "version: 2\nobservability: {}\n"},
		{
			name: "paths and a prefix",
			doc:  "version: 2\nobservability: {tracing: {skipPaths: [/, /favicon.ico, /internal/*]}}\n",
			want: []string{"/", "/favicon.ico", "/internal/*"},
		},
		{
			name:    "an entry without a slash",
			doc:     "version: 2\nobservability: {tracing: {skipPaths: [/, health]}}\n",
			wantErr: "observability.tracing.skipPaths[1] (line 2): invalid value: " + skipPathsText,
		},
		{
			name:    "a lone star",
			doc:     "version: 2\nobservability: {tracing: {skipPaths: ['*']}}\n",
			wantErr: "observability.tracing.skipPaths[0] (line 2): invalid value: " + skipPathsText,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Observability.Tracing.SkipPaths)
		})
	}
}
