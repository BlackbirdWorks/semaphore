package s3publish_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
)

// otherObjects is a publication of another flag set than the standard one, under other object names.
func otherObjects(t *testing.T) []s3publish.Object {
	t.Helper()

	return []s3publish.Object{
		{
			Name: "other-flags", Kind: controlplane.KindFlags, Format: controlplane.FormatYAML,
			Body: flagsBody(t, otherName),
		},
		{
			Name: "other-sets", Kind: controlplane.KindFlagSets, Format: controlplane.FormatYAML,
			Body: flagSetBody(t, controlplane.FlagSet{
				Name: otherName, Sources: []string{"other-flags"}, APIKeys: []string{"other-api-key-0001"},
			}),
		},
	}
}

// TestPublisher_SignedManifestNamesOnlyWhatTheRequestWrote: someone who can write the store, and holds no key, puts a
// live manifest that names objects of their own. An honest publication of a different flag set then signs a new
// manifest: that manifest must list exactly the objects of the request, so the publisher never signs a reference to
// content it did not write.
func TestPublisher_SignedManifestNamesOnlyWhatTheRequestWrote(t *testing.T) {
	t.Parallel()

	tests := []struct {
		request func(t *testing.T) []s3publish.Object
		name    string
	}{
		{name: "a flag set under other names", request: otherObjects},
		{name: "the same names with other content", request: func(t *testing.T) []s3publish.Object {
			t.Helper()

			return standardObjects(t, "honest")
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			signer, verifier := signKeys(t)
			fake := newFake()

			planted := plant(t, fake, nil, plantedGeneration)
			attacker := manifestObjectsOf(t, planted)
			require.NotEmpty(t, attacker)

			objects := tt.request(t)

			res, err := newPublisher(t, fake, func(c *s3publish.Config) { c.Signer = signer }).
				Publish(t.Context(), s3publish.Request{Objects: objects})
			require.NoError(t, err)
			assert.True(t, res.Written)

			live := mustBody(t, fake, manifestKey)
			verifies(t, fake, verifier, manifestKey)
			assert.Empty(t, signedAnywhere(fake, verifier, planted), "nothing of the planted manifest is signed")

			var wantKeys []string

			for i := range objects {
				wantKeys = append(wantKeys, objectKey(t, objects[i].Body))
			}

			got := manifestObjectsOf(t, live)
			assert.ElementsMatch(t, wantKeys, got, "the signed manifest lists the objects of the request and no other")

			for _, key := range attacker {
				if slices.Contains(wantKeys, key) {
					continue // identical content is the same object, whoever wrote it
				}

				assert.NotContains(t, got, key, "the signed manifest does not name an object that the attacker planted")
			}
		})
	}
}

// manifestObjectsOf returns the object keys that a manifest names, without the prefix of the publisher.
func manifestObjectsOf(t *testing.T, body []byte) []string {
	t.Helper()

	manifest, _, err := controlplane.UnmarshalManifest(body)
	require.NoError(t, err)

	keys := make([]string, 0, len(manifest.Objects))

	for i := range manifest.Objects {
		keys = append(keys, manifest.Objects[i].Key)
	}

	return keys
}
