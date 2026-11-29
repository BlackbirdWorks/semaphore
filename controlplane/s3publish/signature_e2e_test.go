//go:build docker

package s3publish_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
)

// A signed publish, a second one and a rollback on the emulator: every manifest has a signature of its exact bytes
// in the document next to it, written with the conditional writes of the emulator.
func TestE2EEmulatorSignedPublish(t *testing.T) {
	t.Parallel()

	env := newE2E(t)
	signer, verifier := signKeys(t)

	pub, err := s3publish.New(env.client, &s3publish.Config{
		Bucket: env.bucket, Channel: testChannel, Connection: testConnection, Signer: signer,
	})
	require.NoError(t, err)

	verifiesLive := func(key string) {
		t.Helper()

		body, _ := env.get(t, key)
		doc, _ := env.get(t, manifestsig.KeyFor(key))
		require.NoError(t, verifier.Verify(body, doc), key)
	}

	first, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
	require.NoError(t, err)
	assert.True(t, first.Written)
	verifiesLive(manifestKey)
	verifiesLive(first.HistoryKey)

	oldBody, _ := env.get(t, manifestKey)

	second, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "b")})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), second.Generation)
	verifiesLive(manifestKey)

	doc, _ := env.get(t, manifestKey+manifestsig.KeySuffix)
	require.NoError(t, verifier.Verify(oldBody, doc), "the signature of the replaced manifest is still there")

	rolled, err := pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
	require.NoError(t, err)
	assert.Equal(t, uint64(3), rolled.Generation)
	verifiesLive(manifestKey)

	body, _ := env.get(t, manifestKey)
	parsed, _, err := controlplane.UnmarshalManifest(body)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), parsed.Generation)
}
