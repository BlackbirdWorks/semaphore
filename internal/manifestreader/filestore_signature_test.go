package manifestreader_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// publishSignedFiles writes the objects, the signature document and then the manifest, each atomically.
func publishSignedFiles(
	t *testing.T, root string, signer *manifestsig.Signer, gen uint64, before []manifestsig.Signature, objs ...obj,
) []manifestsig.Signature {
	t.Helper()

	for _, o := range objs {
		atomicWrite(t, filepath.Join(root, filepath.FromSlash(keyOf(t, o))), []byte(o.content))
	}

	raw := mustMarshal(t, manifestOf(t, gen, objs...))
	sigs := append(append([]manifestsig.Signature(nil), before...), signer.Sign(raw))

	doc := &manifestsig.Document{}
	for _, sig := range sigs {
		doc.Add(sig)
	}

	out, err := doc.Marshal()
	require.NoError(t, err)

	atomicWrite(t, filepath.Join(root, filepath.FromSlash(sigKey)), out)
	atomicWrite(t, filepath.Join(root, filepath.FromSlash(manifestKey)), raw)

	return sigs
}

func TestFileReader_SignatureVerification(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}
	signer := sigSigner(t, idFirst, 1)

	t.Run("a signed publication is served and a tampered one is not", func(t *testing.T) {
		t.Parallel()

		root := t.TempDir()
		before := publishSignedFiles(t, root, signer, 1, nil, alpha)

		rdr := startFileRig(t, root, trusting(t))
		assert.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())
		assert.Equal(t, accepted(1, 1), rdr.reader.Status().Manifest)

		// an unsigned manifest of generation 2 replaces the signed one
		publishFiles(t, root, 2, alpha2)
		rdr.roundCalls()

		status := rdr.reader.Status()
		assert.Equal(t, manifestreader.ReasonSignatureMismatch, status.Manifest.Reason)
		assert.Equal(t, uint64(1), status.Manifest.Generation)
		assert.Nil(t, rdr.snapshot())

		// the signature arrives: the manifest, unchanged on disk, is accepted
		doc := &manifestsig.Document{}
		for _, sig := range before {
			doc.Add(sig)
		}

		doc.Add(signer.Sign(mustMarshal(t, manifestOf(t, 2, alpha2))))

		out, err := doc.Marshal()
		require.NoError(t, err)

		atomicWrite(t, filepath.Join(root, filepath.FromSlash(sigKey)), out)
		rdr.roundCalls()

		assert.Equal(t, snapOf(2, allOK(t, alpha2)), rdr.snapshot())
		assert.Equal(t, accepted(2, 1), rdr.reader.Status().Manifest)
	})

	t.Run("no signature file", func(t *testing.T) {
		t.Parallel()

		root := t.TempDir()
		publishFiles(t, root, 1, alpha)

		rdr := startFileRig(t, root, trusting(t))
		status := rdr.reader.Status()

		assert.Equal(t, manifestreader.OutcomeInvalid, status.Manifest.Outcome)
		assert.Equal(t, manifestreader.ReasonSignatureMissing, status.Manifest.Reason)
		assert.Nil(t, rdr.snapshot())
	})
}
