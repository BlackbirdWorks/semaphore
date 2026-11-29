package manifestreader_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// TestReader_SignatureRestoredStaleContentIsNotServed: the saved manifest is signed and verifies, but the stale
// entries of the state directory name content whose checksum no signature covers (it is not in the manifest). With
// verification on, whoever can write the state directory must not get such bytes served for a name.
func TestReader_SignatureRestoredStaleContentIsNotServed(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	beta := obj{name: nameBeta, content: `{"beta":2}`}
	evil := `{"evil":true}`
	raw := mustMarshal(t, manifestOf(t, 2, alpha, beta))
	signature := sigDocBytes(t, sigSigner(t, idFirst, 1).Sign(raw))

	tests := []struct {
		name       string
		noVerifier bool
		wantEvil   bool
	}{
		{name: "verification on: the stale content is dropped"},
		{name: "verification off: unchanged", noVerifier: true, wantEvil: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hooks := manifestreader.Hooks{Restore: func() (*manifestreader.Restored, error) {
				return &manifestreader.Restored{
					ETag: etagOf(raw), Manifest: raw, Signature: signature,
					// alpha's current object is absent: only an unsigned stale entry could fill it
					Objects: [][]byte{[]byte(beta.content), []byte(evil)},
					Stale: []manifestreader.StaleObject{{
						Name: nameAlpha, Kind: controlplane.KindFlags, Format: controlplane.FormatJSON,
						Checksum: controlplane.ChecksumOf([]byte(evil)),
					}},
				}, nil
			}}

			opts := []manifestreader.Option{manifestreader.WithHooks(hooks)}
			if !tt.noVerifier {
				opts = append(opts, trusting(t))
			}

			rdr := launchRig(t, newFakeStore(), &manifestreader.Config{DisableJitter: true}, opts...)
			rdr.settle()

			snap := rdr.snapshot()
			require.NotNil(t, snap)

			if tt.wantEvil {
				assert.Equal(t, []byte(evil), snap.Objects[nameAlpha].Bytes)

				return
			}

			assert.NotEqual(t, []byte(evil), snap.Objects[nameAlpha].Bytes)
			assert.Empty(t, snap.Objects[nameAlpha].Bytes)
		})
	}
}

// TestReader_SignatureForcedRefreshIsVerified: a refresh that is asked for (the OFREP flagConfigEtag path) reads the
// manifest like a poll and gets no shortcut: an unsigned or forged generation is not served, a signed one is.
func TestReader_SignatureForcedRefreshIsVerified(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}

	tests := []struct {
		name        string
		wantGen     uint64
		seed        byte
		unsigned    bool
		wantChanged bool
	}{
		{name: "signed", seed: 2, wantGen: 2, wantChanged: true},
		{name: "unsigned", unsigned: true, wantGen: 1},
		{name: "forged under a trusted id", seed: 9, wantGen: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			before := putSigned(t, store, sigSigner(t, idFirst, 1), 1, nil, alpha)
			rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))

			if tt.unsigned {
				store.put(keyOf(t, alpha2), []byte(alpha2.content))
				store.put(manifestKey, mustMarshal(t, manifestOf(t, 2, alpha2)))
			} else {
				putSigned(t, store, sigSigner(t, idSecond, tt.seed), 2, before, alpha2)
			}

			result, err := rdr.reader.Refresh(t.Context())
			require.NoError(t, err)

			assert.Equal(t, tt.wantGen, result.Generation)
			assert.Equal(t, tt.wantChanged, result.Changed)
			assert.Equal(t, tt.wantGen, rdr.snapshot().Generation)
		})
	}
}

// TestReader_SignatureRestoredETagIsNotTrusted: the saved ETag is not covered by the signature. A state directory that
// holds an older but validly signed manifest next to the ETag of the manifest the store serves now would make the
// first poll a 304 and keep the old generation. With verification on the saved ETag is not sent: the first poll
// reads the manifest, and the current generation is served.
func TestReader_SignatureRestoredETagIsNotTrusted(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}
	signer := sigSigner(t, idFirst, 1)

	tests := []struct {
		name       string
		noVerifier bool
		wantGen    uint64
	}{
		{name: "verification on: the first poll reads the manifest", wantGen: 2},
		{name: "verification off: unchanged, the saved ETag is sent", noVerifier: true, wantGen: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			first := putSigned(t, store, signer, 1, nil, alpha)
			old := mustMarshal(t, manifestOf(t, 1, alpha))
			putSigned(t, store, signer, 2, first, alpha2)

			hooks := manifestreader.Hooks{Restore: func() (*manifestreader.Restored, error) {
				return &manifestreader.Restored{
					ETag: manifestETag(store), Manifest: old, Signature: sigDocBytes(t, first...),
					Objects: [][]byte{[]byte(alpha.content)},
				}, nil
			}}

			opts := []manifestreader.Option{manifestreader.WithHooks(hooks)}
			if !tt.noVerifier {
				opts = append(opts, trusting(t))
			}

			rdr := launchRig(t, store, &manifestreader.Config{DisableJitter: true}, opts...)
			rdr.settle()

			snap := rdr.snapshot()
			require.NotNil(t, snap)
			assert.Equal(t, tt.wantGen, snap.Generation)
		})
	}
}
