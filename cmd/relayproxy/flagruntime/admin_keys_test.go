package flagruntime_test

import (
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

func TestResolveAdminKeys(t *testing.T) {
	t.Parallel()

	const uuidKey = "9b2f6c52-7d0e-4f0e-8a51-0f3c2f8d6a11"

	env := map[string]string{"KEY": uuidKey, "KEY_B64": base64.StdEncoding.EncodeToString([]byte(uuidKey))}

	tests := []struct {
		want map[string]struct{}
		name string
		doc  string
	}{
		{name: "plain string key through fromEnv", doc: "[{fromEnv: KEY}]", want: map[string]struct{}{uuidKey: {}}},
		{name: "uuid key through fromEnvB64", doc: "[{fromEnvB64: KEY_B64}]", want: map[string]struct{}{uuidKey: {}}},
		{
			name: "both forms give one key",
			doc:  "[{fromEnv: KEY}, {fromEnvB64: KEY_B64}]",
			want: map[string]struct{}{uuidKey: {}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
				v, ok := env[name]

				return v, ok
			}}

			cfg, err := bootstrap.Parse([]byte("version: 2\nauth:\n  adminKeys: "+tt.doc+"\n"), nil, opts)
			require.NoError(t, err)

			got, err := flagruntime.ResolveAdminKeys(cfg, opts)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
