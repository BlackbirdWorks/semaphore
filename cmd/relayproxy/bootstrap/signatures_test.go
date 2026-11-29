package bootstrap_test

import (
	"bytes"
	"crypto/ed25519"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
)

// publicKeyPEM is the PEM text of the public key of a fixed seed, indented as a block scalar of a key.
func publicKeyPEM(t *testing.T, seed byte) string {
	t.Helper()

	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	pub, ok := priv.Public().(ed25519.PublicKey)
	require.True(t, ok)

	text, err := manifestsig.EncodePublicKey(pub)
	require.NoError(t, err)

	return strings.ReplaceAll(strings.TrimSpace(string(text)), "\n", "\n            ")
}

func TestControlPlane_Signatures(t *testing.T) {
	t.Parallel()

	pem := publicKeyPEM(t, 1)
	other := publicKeyPEM(t, 2)
	entry := func(id, pem string) string {
		return "        - id: " + id + "\n          publicKey: |\n            " + pem + "\n"
	}
	plane := func(required, keys string) string {
		return boundsFile + "controlPlane:\n  connection: disk\n  manifest:\n    key: m.json\n    signatures:\n" +
			required + keys
	}

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
		wantKeys int
	}{
		{
			name:     "verification required with two keys",
			doc:      plane("      required: true\n      keys:\n", entry("a", pem)+entry("b", other)),
			wantKeys: 2,
		},
		{
			name:     "staged keys while off",
			doc:      plane("      required: false\n      keys:\n", entry("a", pem)),
			wantKeys: 1,
		},
		{
			name: "a key file",
			doc: plane(
				"      required: true\n      keys:\n",
				"        - {id: a, publicKeyFile: /etc/semaphore/a.pub}\n",
			),
			wantKeys: 1,
		},
		{
			name: "required without a key", doc: plane("      required: true\n", ""),
			wantErr: bootstrap.ErrMissingValue, wantPath: "controlPlane.manifest.signatures.keys",
		},
		{
			name:     "a duplicate id",
			doc:      plane("      required: true\n      keys:\n", entry("a", pem)+entry("a", other)),
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "controlPlane.manifest.signatures.keys[1].id",
		},
		{
			name: "a bad id", doc: plane("      required: true\n      keys:\n", entry("a b", pem)),
			wantErr: bootstrap.ErrInvalidValue, wantPath: "controlPlane.manifest.signatures.keys[0].id",
		},
		{
			name: "no key text", doc: plane("      required: true\n      keys:\n", "        - {id: a}\n"),
			wantErr: bootstrap.ErrInvalidValue, wantPath: "controlPlane.manifest.signatures.keys[0]",
		},
		{
			name: "both key text and key file", doc: plane("      required: true\n      keys:\n",
				"        - {id: a, publicKey: x, publicKeyFile: /a.pub}\n"),
			wantErr: bootstrap.ErrInvalidValue, wantPath: "controlPlane.manifest.signatures.keys[0]",
		},
		{
			name:     "a key that is not PEM",
			doc:      plane("      required: true\n      keys:\n", "        - {id: a, publicKey: junk}\n"),
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "controlPlane.manifest.signatures.keys[0].publicKey",
		},
		{
			name: "a signature key too long for an http store",
			doc: "version: 2\nconnections:\n  web: {type: http, url: 'https://example.com/control'}\n" +
				"controlPlane:\n  connection: web\n  manifest:\n    key: " + strings.Repeat("a", 1022) +
				"\n    signatures:\n      required: true\n      keys:\n" + entry("a", pem),
			wantErr: bootstrap.ErrInvalidValue, wantPath: "controlPlane.manifest.key",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{SkipRelayChecks: true})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				var listed *bootstrap.Error

				require.ErrorAs(t, err, &listed)
				assert.Equal(t, tt.wantPath, listed.Path)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, cfg.ControlPlane.Manifest.Signatures)
			assert.Len(t, cfg.ControlPlane.Manifest.Signatures.Keys, tt.wantKeys)
		})
	}

	cfg, err := bootstrap.Parse(
		[]byte(boundsFile+boundsPlane("disk", "{key: m.json}")),
		nil,
		bootstrap.LoadOptions{SkipRelayChecks: true},
	)
	require.NoError(t, err)
	assert.Nil(t, cfg.ControlPlane.Manifest.Signatures, "verification is off unless it is configured")
}
