package manifestreader_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// The signature object is one more key of the HTTP store, whatever validators the server sends.
func TestHTTPReader_SignatureVerification(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}
	signer := sigSigner(t, idFirst, 1)

	for _, variant := range httpVariants() {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()

			backend := newHTTPBackend(variant.kind)
			srv := httptest.NewServer(backend)
			store := storeOn(t, srv.URL+httpBasePath, nil)

			t.Cleanup(srv.Close)

			put := func(key string, data []byte) { require.NoError(t, backend.Overwrite(key, data)) }

			put(keyOf(t, alpha), []byte(alpha.content))

			first := mustMarshal(t, manifestOf(t, 1, alpha))
			sigs := make([]manifestsig.Signature, 0, 2)
			sigs = append(sigs, signer.Sign(first))
			putDoc := func(items ...manifestsig.Signature) {
				doc := &manifestsig.Document{}
				for _, sig := range items {
					doc.Add(sig)
				}

				out, err := doc.Marshal()
				require.NoError(t, err)

				put(sigKey, out)
			}

			putDoc(sigs...)
			put(manifestKey, first)

			rdr := launchRig(t, store, &manifestreader.Config{DisableJitter: true}, trusting(t))
			rdr.settle()
			assert.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())

			// the manifest of generation 2 first, its signature after it
			put(keyOf(t, alpha2), []byte(alpha2.content))

			second := mustMarshal(t, manifestOf(t, 2, alpha2))
			put(manifestKey, second)
			rdr.round()
			assert.Equal(t, manifestreader.ReasonSignatureMismatch, rdr.reader.Status().Manifest.Reason)
			assert.Nil(t, rdr.snapshot())

			putDoc(append(sigs, signer.Sign(second))...)
			rdr.round()
			assert.Equal(t, snapOf(2, allOK(t, alpha2)), rdr.snapshot())
			assert.Equal(t, accepted(2, 1), rdr.reader.Status().Manifest)
		})
	}
}
