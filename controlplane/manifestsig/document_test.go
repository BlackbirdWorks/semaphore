package manifestsig_test

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
)

const (
	manifestText = "apiVersion: semaphore/v1\nkind: Manifest\ngeneration: 7\n"
	idOld        = "old"
)

func manifestBytes() []byte { return []byte(manifestText) }

// docOf encodes the signatures as a version 1 document.
func docOf(t *testing.T, sigs ...manifestsig.Signature) []byte {
	t.Helper()

	out, err := json.Marshal(manifestsig.Document{Version: manifestsig.DocumentVersion, Signatures: sigs})
	require.NoError(t, err)

	return out
}

func TestVerifier_Verify(t *testing.T) {
	t.Parallel()

	trusted, _ := seeded(1)
	rotated, _ := seeded(2)
	verifier, err := manifestsig.NewVerifier(
		manifestsig.PublicKey{ID: idOld, Key: trusted}, manifestsig.PublicKey{ID: "new", Key: rotated},
	)
	require.NoError(t, err)

	oldSigner, newSigner := signerOf(t, idOld, 1), signerOf(t, "new", 2)
	stranger := signerOf(t, idOld, 9) // the id of a trusted key, another private key
	other := signerOf(t, "unknown", 1)
	good := oldSigner.Sign(manifestBytes())

	flipped := good
	flipped.Signature = base64.StdEncoding.EncodeToString(make([]byte, 64))

	upperAlgorithm := good
	upperAlgorithm.Algorithm = "ED25519"

	otherAlgorithm := good
	otherAlgorithm.Algorithm = "ed448"

	tests := []struct {
		wantErr  error
		name     string
		doc      []byte
		manifest []byte
	}{
		{name: "signed by the first key", doc: docOf(t, good), manifest: manifestBytes()},
		{name: "signed by the second key", doc: docOf(t, newSigner.Sign(manifestBytes())), manifest: manifestBytes()},
		{
			name: "found among the signatures of other manifests", manifest: manifestBytes(),
			doc: docOf(t, oldSigner.Sign([]byte("older")), good, oldSigner.Sign([]byte("newer"))),
		},
		{name: "no document", doc: nil, manifest: manifestBytes(), wantErr: manifestsig.ErrMissing},
		{name: "empty document", doc: []byte{}, manifest: manifestBytes(), wantErr: manifestsig.ErrMissing},
		{name: "not JSON", doc: []byte("signature"), manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed},
		{
			name:     "unsupported version",
			doc:      []byte(`{"version":2,"signatures":[]}`),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrMalformed,
		},
		{name: "no signature in it", doc: docOf(t), manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed},
		{name: "bad base64", doc: docOf(t, manifestsig.Signature{
			Algorithm: manifestsig.AlgorithmEd25519, KeyID: idOld, ManifestSHA256: good.ManifestSHA256,
			Signature: "!!!",
		}), manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed},
		{name: "signature of a wrong length", doc: docOf(t, manifestsig.Signature{
			Algorithm:      "ed25519",
			KeyID:          idOld,
			ManifestSHA256: good.ManifestSHA256,
			Signature:      base64.StdEncoding.EncodeToString([]byte("short")),
		}), manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed},
		{name: "bad digest", doc: docOf(t, manifestsig.Signature{
			Algorithm: manifestsig.AlgorithmEd25519, KeyID: idOld, ManifestSHA256: "abc", Signature: good.Signature,
		}), manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed},
		{name: "bad key id", doc: docOf(t, manifestsig.Signature{
			Algorithm:      manifestsig.AlgorithmEd25519,
			KeyID:          "a b",
			ManifestSHA256: good.ManifestSHA256,
			Signature:      good.Signature,
		}), manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed},
		{name: "no algorithm", doc: docOf(t, manifestsig.Signature{
			KeyID: idOld, ManifestSHA256: good.ManifestSHA256, Signature: good.Signature,
		}), manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed},
		{
			name:     "data after the document",
			doc:      append(docOf(t, good), []byte(`{"version":1}`)...),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrMalformed,
		},
		{
			name:     "an algorithm name in another case is another algorithm",
			doc:      docOf(t, upperAlgorithm),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrUnknownKey,
		},
		{
			name:     "too large",
			doc:      []byte(strings.Repeat(" ", manifestsig.MaxDocumentBytes+1)),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrMalformed,
		},
		{
			name: "too many signatures", manifest: manifestBytes(), wantErr: manifestsig.ErrMalformed,
			doc: docOf(t, repeated(good, manifestsig.MaxSignatures+1)...),
		},
		{
			name:     "a signature of other bytes",
			doc:      docOf(t, oldSigner.Sign([]byte("other"))),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrMismatch,
		},
		{
			name:     "the manifest changed after signing",
			doc:      docOf(t, good),
			manifest: append([]byte("# edit\n"), manifestBytes()...),
			wantErr:  manifestsig.ErrMismatch,
		},
		{
			name:     "an untrusted key id",
			doc:      docOf(t, other.Sign(manifestBytes())),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrUnknownKey,
		},
		{
			name:     "another algorithm",
			doc:      docOf(t, otherAlgorithm),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrUnknownKey,
		},
		{
			name:     "a trusted id with another private key",
			doc:      docOf(t, stranger.Sign(manifestBytes())),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrInvalid,
		},
		{
			name:     "a signature that does not verify",
			doc:      docOf(t, flipped),
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrInvalid,
		},
		{
			name:     "an invalid one and an untrusted one is invalid",
			manifest: manifestBytes(),
			wantErr:  manifestsig.ErrInvalid,
			doc:      docOf(t, other.Sign(manifestBytes()), flipped),
		},
		{
			name: "an untrusted one and a good one is accepted", manifest: manifestBytes(),
			doc: docOf(t, other.Sign(manifestBytes()), good),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			verr := verifier.Verify(tt.manifest, tt.doc)
			if tt.wantErr == nil {
				require.NoError(t, verr)

				return
			}

			require.ErrorIs(t, verr, tt.wantErr)
		})
	}
}

func repeated(sig manifestsig.Signature, count int) []manifestsig.Signature {
	out := make([]manifestsig.Signature, count)
	for i := range out {
		out[i] = sig
		out[i].KeyID = "k" + strings.Repeat("x", i)
	}

	return out
}

func TestDocument_Add(t *testing.T) {
	t.Parallel()

	signer := signerOf(t, idOld, 1)
	sigFor := func(text string) manifestsig.Signature { return signer.Sign([]byte(text)) }

	tests := []struct {
		name       string
		start      []string
		add        string
		wantDigest []string
	}{
		{name: "into an empty document", add: "a", wantDigest: []string{"a"}},
		{name: "appended last", start: []string{"a", "b"}, add: "c", wantDigest: []string{"a", "b", "c"}},
		{
			name:       "the same pair again moves to the end",
			start:      []string{"a", "b"},
			add:        "a",
			wantDigest: []string{"b", "a"},
		},
		{
			name: "the oldest are dropped", start: []string{"a", "b", "c", "d", "e", "f", "g", "h"}, add: "i",
			wantDigest: []string{"b", "c", "d", "e", "f", "g", "h", "i"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := &manifestsig.Document{}
			for _, text := range tt.start {
				doc.Add(sigFor(text))
			}

			doc.Add(sigFor(tt.add))

			got := make([]string, 0, len(tt.wantDigest))

			for _, want := range tt.wantDigest {
				got = append(got, manifestsig.DigestOf([]byte(want)))
			}

			have := make([]string, 0, len(doc.Signatures))

			for i := range doc.Signatures {
				have = append(have, doc.Signatures[i].ManifestSHA256)
			}

			assert.Equal(t, got, have)
			assert.Equal(t, manifestsig.DocumentVersion, doc.Version)
			assert.True(t, doc.Has(manifestsig.DigestOf([]byte(tt.add)), idOld))
			assert.False(t, doc.Has(manifestsig.DigestOf([]byte(tt.add)), "other-key"))
		})
	}
}

func TestDocument_Marshal(t *testing.T) {
	t.Parallel()

	doc := &manifestsig.Document{}
	doc.Add(signerOf(t, idOld, 1).Sign(manifestBytes()))

	out, err := doc.Marshal()
	require.NoError(t, err)

	parsed, err := manifestsig.Parse(out)
	require.NoError(t, err)
	assert.Equal(t, doc, parsed)
	assert.True(t, strings.HasSuffix(string(out), "}\n"))
	assert.Equal(t, "manifests/stable.yaml.sig", manifestsig.KeyFor("manifests/stable.yaml"))
}

func TestParseLenient(t *testing.T) {
	t.Parallel()

	good := manifestsig.Signature{
		Algorithm: manifestsig.AlgorithmEd25519, KeyID: "k", ManifestSHA256: manifestsig.DigestOf(manifestBytes()),
		Signature: base64.StdEncoding.EncodeToString(make([]byte, 64)),
	}
	long := good
	long.Algorithm = strings.Repeat("x", 33)

	entry, err := json.Marshal(good)
	require.NoError(t, err)

	tests := []struct {
		name    string
		data    string
		want    []manifestsig.Signature
		wantNil bool
	}{
		{name: "empty", data: "", wantNil: true},
		{name: "not json", data: "garbage", wantNil: true},
		{name: "other version", data: `{"version":2,"signatures":[]}`, wantNil: true},
		{name: "unreadable envelope", data: `{"version":1,"signatures":"x"}`, wantNil: true},
		{name: "well formed", data: string(docOf(t, good)), want: []manifestsig.Signature{good}},
		{
			name: "entry of the wrong type", data: `{"version":1,"signatures":[` + string(entry) + `,7,` +
				`{"algorithm":7,"keyId":"k"},` + string(entry) + `]}`,
			want: []manifestsig.Signature{good, good},
		},
		{name: "oversize algorithm", data: string(docOf(t, long, good)), want: []manifestsig.Signature{good}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := manifestsig.ParseLenient([]byte(tt.data))
			if tt.wantNil {
				assert.Nil(t, doc)

				return
			}

			require.NotNil(t, doc)
			assert.Equal(t, tt.want, doc.Signatures)
		})
	}
}

// TestParse_WrongTypedEntry: the lenient salvage of an entry must not loosen the strict reader.
func TestParse_WrongTypedEntry(t *testing.T) {
	t.Parallel()

	data := []byte(`{"version":1,"signatures":[{"algorithm":7,"keyId":"k"}]}`)

	_, err := manifestsig.Parse(data)
	require.ErrorIs(t, err, manifestsig.ErrMalformed)

	trusted, _ := seeded(1)
	verifier, err := manifestsig.NewVerifier(manifestsig.PublicKey{ID: idOld, Key: trusted})
	require.NoError(t, err)
	require.ErrorIs(t, verifier.Verify(manifestBytes(), data), manifestsig.ErrMalformed)
}
