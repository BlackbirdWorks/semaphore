package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// adminUUID is an admin key in the shape of a UUID. The owner's keys are plain strings that happen to be UUIDs, so
// the parser must keep one exactly as written. The key is built at run time: no UUID is written in a committed file.
func adminUUID() string {
	return testsecret.Decode("N2Q5ZjFlMGMtNmE0My00YzJlLTlkNTctMGY2YjNmMGYxYTEx")
}

// TestParseAdminKeysUUID: a UUID-shaped admin key is read as the plain string it is, as an unquoted or quoted item of
// a flow list or a block list, beside a reference, and it resolves to exactly that key.
func TestParseAdminKeysUUID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		keys string
	}{
		{"flow list, unquoted", "[" + adminUUID() + ", {fromEnv: K}]"},
		{"flow list, quoted", "[\"" + adminUUID() + "\", {fromEnv: K}]"},
		{"block list, unquoted", "\n    - " + adminUUID() + "\n    - {fromEnv: K}"},
		{"block list, quoted", "\n    - '" + adminUUID() + "'\n    - {fromEnv: K}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nauth:\n  adminKeys: " + tt.keys + "\n"
			cfg, err := bootstrap.Parse([]byte(doc), nil, options(envMap{"K": "x"}, nil, false))
			require.NoError(t, err)
			require.Len(t, cfg.Auth.AdminKeys, 2)

			assert.True(t, cfg.Auth.AdminKeys[0].IsInline())

			got, err := cfg.Auth.AdminKeys[0].Resolve(options(nil, nil, false))
			require.NoError(t, err)
			assert.Equal(t, adminUUID(), got.Reveal())
		})
	}
}
