package s3publish_test

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/testhelpers/s3fake"
)

// plantedGeneration is the generation of the manifest that the attacker writes: far above the honest ones.
const plantedGeneration = 50

// signKeysOf returns a signer and its verifier for a key id and a seed byte (signKeys is id "release", seed 1).
func signKeysOf(t *testing.T, id string, seed byte) (*manifestsig.Signer, *manifestsig.Verifier) {
	t.Helper()

	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	text, err := manifestsig.EncodePrivateKey(priv)
	require.NoError(t, err)

	signer, err := manifestsig.NewSigner(id, text)
	require.NoError(t, err)

	verifier, err := manifestsig.NewVerifier(signer.Public())
	require.NoError(t, err)

	return signer, verifier
}

// plant writes a manifest the way someone with write access to the store, and no private key, would: through an
// unsigned publisher. It returns the exact bytes of the planted manifest.
func plant(t *testing.T, fake *s3fake.Fake, mutate func(*s3publish.Config), generation uint64) []byte {
	t.Helper()

	pub := newPublisher(t, fake, mutate)

	_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "evil"), Generation: generation})
	require.NoError(t, err)

	key := manifestKey

	if mutate != nil {
		cfg := s3publish.Config{}
		mutate(&cfg)

		if cfg.Channel == canaryChannel {
			key = canaryKey
		}
	}

	body, found := fake.Body(key)
	require.True(t, found)

	return body
}

// signedAnywhere returns the signature objects of the bucket that hold a valid signature of the bytes.
func signedAnywhere(fake *s3fake.Fake, verifier *manifestsig.Verifier, body []byte) []string {
	var found []string

	for _, key := range fake.Keys() {
		if !strings.HasSuffix(key, manifestsig.KeySuffix) {
			continue
		}

		doc, _ := fake.Body(key)
		if verifier.Verify(body, doc) == nil {
			found = append(found, key)
		}
	}

	return found
}

// TestPublisher_SigningIsNotAnOracle: whoever can write the store, and holds no key, must never get a manifest signed
// by an honest publisher, however the publisher reads it back as the manifest it replaces.
func TestPublisher_SigningIsNotAnOracle(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	t.Run("an honest publication does not sign the manifest it replaces", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		planted := plant(t, fake, nil, plantedGeneration)

		pub := newPublisher(t, fake, sign)

		res, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "b")})
		require.NoError(t, err)
		assert.True(t, res.Written)
		assert.Equal(t, uint64(plantedGeneration+1), res.Generation)

		assert.Empty(t, signedAnywhere(fake, verifier, planted),
			"no signature of the planted bytes exists in the bucket")
		require.Error(t, verifier.Verify(planted, mustBody(t, fake, sigFile)),
			"a relay that requires signatures does not accept the planted manifest put back")
		assert.NotEmpty(t, res.Warnings, "the unsigned history copy is announced")
		assert.Contains(t, strings.Join(res.Warnings, "\n"), "generation 51 was taken from the manifest",
			"a generation read from unsigned content is announced")
		verifies(t, fake, verifier, manifestKey)
		verifies(t, fake, verifier, historyKey(plantedGeneration+1))

		// the history copy of the planted manifest exists, unsigned
		held, found := fake.Body(historyKey(plantedGeneration))
		require.True(t, found)
		assert.Equal(t, planted, held)

		_, found = fake.Body(historyKey(plantedGeneration) + manifestsig.KeySuffix)
		assert.False(t, found)
	})

	t.Run("a repeated publication does not sign it either", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		planted := plant(t, fake, nil, plantedGeneration)
		objects := standardObjects(t, "b")

		pub := newPublisher(t, fake, sign)
		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: objects})
		require.NoError(t, err)

		_, err = pub.Publish(t.Context(), s3publish.Request{Objects: objects})
		require.NoError(t, err)

		assert.Empty(t, signedAnywhere(fake, verifier, planted))
	})

	t.Run("a rollback does not sign the manifest it replaces", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		pub := newPublisher(t, fake, sign)

		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		_, err = pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "b")})
		require.NoError(t, err)

		// the attacker replaces the live manifest of generation 2 with a manifest of generation 50
		fake.Remove(manifestKey)
		planted := plant(t, fake, nil, plantedGeneration)

		_, err = pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
		require.NoError(t, err)

		assert.Empty(t, signedAnywhere(fake, verifier, planted))
	})

	t.Run("a promotion does not sign the manifest it replaces", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		canary := newPublisher(t, fake, func(c *s3publish.Config) { c.Channel = canaryChannel; c.Signer = signer })

		_, err := canary.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		planted := plant(t, fake, nil, plantedGeneration)

		_, err = newPublisher(t, fake, sign).Promote(t.Context(), s3publish.PromoteRequest{From: canaryChannel})
		require.NoError(t, err)

		assert.Empty(t, signedAnywhere(fake, verifier, planted))
	})
}

func mustBody(t *testing.T, fake *s3fake.Fake, key string) []byte {
	t.Helper()

	body, found := fake.Body(key)
	require.True(t, found, key)

	return body
}

// copyBucket seeds the content-addressed objects of src into dst.
func copyBucket(src, dst *s3fake.Fake) {
	for _, key := range src.Keys() {
		if !strings.HasPrefix(key, "objects/") {
			continue
		}

		body, _ := src.Body(key)
		dst.Seed(key, body)
	}
}

// plantedHistory builds a bucket whose history copy of generation 1 was replaced by a manifest of someone else that
// lists objects that exist in the bucket: the honest generations are 1 and 2, signed.
func plantedHistory(t *testing.T, signer *manifestsig.Signer) *s3fake.Fake {
	t.Helper()

	fake := newFake()
	pub := newPublisher(t, fake, func(c *s3publish.Config) { c.Signer = signer })

	for _, label := range []string{"a", "b"} {
		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, label)})
		require.NoError(t, err)
	}

	other := newFake()
	evil := plant(t, other, nil, 1)
	copyBucket(other, fake)

	// the manifest of the attacker is put in the place of the history copy; its signature object is whatever was there
	fake.Seed(historyKey(1), evil)

	return fake
}

func TestPublisher_RollbackRefusesUnverifiedHistory(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	t.Run("a replaced history copy is refused and nothing is written", func(t *testing.T) {
		t.Parallel()

		fake := plantedHistory(t, signer)
		before := mustBody(t, fake, manifestKey)
		beforeSig := mustBody(t, fake, sigFile)

		_, err := newPublisher(t, fake, sign).Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
		require.ErrorIs(t, err, s3publish.ErrUnverified)

		assert.Equal(t, before, mustBody(t, fake, manifestKey))
		assert.Equal(t, beforeSig, mustBody(t, fake, sigFile))
	})

	t.Run("a dry run is refused too", func(t *testing.T) {
		t.Parallel()

		_, err := newPublisher(t, plantedHistory(t, signer), sign).Rollback(
			t.Context(), s3publish.RollbackRequest{To: 1, DryRun: true})
		require.ErrorIs(t, err, s3publish.ErrUnverified)
	})

	t.Run("the override signs it, with a warning", func(t *testing.T) {
		t.Parallel()

		fake := plantedHistory(t, signer)

		res, err := newPublisher(t, fake, sign).Rollback(
			t.Context(), s3publish.RollbackRequest{To: 1, SignUnverified: true})
		require.NoError(t, err)
		assert.True(t, res.Written)
		require.Len(t, res.Warnings, 1)
		assert.Contains(t, res.Warnings[0], "not verified")
		verifies(t, fake, verifier, manifestKey)
	})

	t.Run("a history copy that was never signed is refused", func(t *testing.T) {
		t.Parallel()

		fake := newFake()

		_, err := newPublisher(t, fake, nil).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		pub := newPublisher(t, fake, sign)

		res, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "b")})
		require.NoError(t, err)
		require.NotEmpty(t, res.Warnings, "the unsigned history copy of generation 1 is announced")
		assert.Contains(t, strings.Join(res.Warnings, "\n"), historyKey(1))

		_, err = pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
		require.ErrorIs(t, err, s3publish.ErrUnverified)

		_, err = pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1, SignUnverified: true})
		require.NoError(t, err)
		verifies(t, fake, verifier, manifestKey)
	})

	t.Run("a store failure of the signature read is not overridable", func(t *testing.T) {
		t.Parallel()

		fake := plantedHistory(t, signer)
		fake.Before = func(call string) error {
			if call == "GET "+historyKey(1)+manifestsig.KeySuffix {
				return s3fake.APIError("InternalError")
			}

			return nil
		}

		req := s3publish.RollbackRequest{To: 1, SignUnverified: true}

		_, err := newPublisher(t, fake, sign).Rollback(t.Context(), req)
		require.ErrorIs(t, err, s3publish.ErrSignature)
	})

	t.Run("without a signer nothing is checked", func(t *testing.T) {
		t.Parallel()

		pub := newPublisher(t, plantedHistory(t, signer), nil)

		_, err := pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
		require.NoError(t, err)
	})
}

func TestPublisher_PromoteRefusesUnverifiedSource(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	planted := func(t *testing.T) (*s3fake.Fake, []byte) {
		t.Helper()

		fake := newFake()
		body := plant(t, fake, func(c *s3publish.Config) { c.Channel = canaryChannel }, 1)

		return fake, body
	}

	t.Run("a source manifest that nobody signed is refused", func(t *testing.T) {
		t.Parallel()

		fake, body := planted(t)

		_, err := newPublisher(t, fake, sign).Promote(
			t.Context(), s3publish.PromoteRequest{From: canaryChannel, CreateTarget: true})
		require.ErrorIs(t, err, s3publish.ErrUnverified)

		_, found := fake.Body(manifestKey)
		assert.False(t, found)
		assert.Empty(t, signedAnywhere(fake, verifier, body))
	})

	t.Run("a source manifest with a signature of another manifest is refused", func(t *testing.T) {
		t.Parallel()

		fake, _ := planted(t)
		other := newFake()

		_, err := newPublisher(t, other, func(c *s3publish.Config) { c.Channel = canaryChannel; c.Signer = signer }).
			Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "honest")})
		require.NoError(t, err)

		fake.Seed(canaryKey+manifestsig.KeySuffix, mustBody(t, other, canaryKey+manifestsig.KeySuffix))

		_, err = newPublisher(t, fake, sign).Promote(
			t.Context(), s3publish.PromoteRequest{From: canaryChannel, CreateTarget: true})
		require.ErrorIs(t, err, s3publish.ErrUnverified)
	})

	t.Run("the override signs it, with a warning", func(t *testing.T) {
		t.Parallel()

		fake, _ := planted(t)

		res, err := newPublisher(t, fake, sign).Promote(
			t.Context(), s3publish.PromoteRequest{From: canaryChannel, CreateTarget: true, SignUnverified: true})
		require.NoError(t, err)
		assert.True(t, res.Written)
		require.NotEmpty(t, res.Warnings)
		assert.Contains(t, res.Warnings[0], "not verified")
		verifies(t, fake, verifier, manifestKey)
	})
}

func TestPublisher_SigningRotation(t *testing.T) {
	t.Parallel()

	oldSigner, oldVerifier := signKeysOf(t, "release-2026", 1)
	newSigner, newVerifier := signKeysOf(t, "release-2027", 2)

	// two generations signed by the old key, then one by the new key
	rotated := func(t *testing.T) *s3fake.Fake {
		t.Helper()

		fake := newFake()
		old := newPublisher(t, fake, func(c *s3publish.Config) { c.Signer = oldSigner })

		for _, label := range []string{"a", "b"} {
			_, err := old.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, label)})
			require.NoError(t, err)
		}

		res, err := newPublisher(t, fake, func(c *s3publish.Config) { c.Signer = newSigner }).Publish(
			t.Context(), s3publish.Request{Objects: standardObjects(t, "c")})
		require.NoError(t, err)
		require.Len(
			t,
			res.Warnings,
			1,
			"the old signature of the replaced manifest was carried: only the generation is announced",
		)
		assert.Contains(t, res.Warnings[0], "was taken from the manifest")

		return fake
	}

	t.Run("the history copy of the replaced manifest keeps the old signature, and no new one", func(t *testing.T) {
		t.Parallel()

		fake := rotated(t)

		verifies(t, fake, oldVerifier, historyKey(2))
		verifies(t, fake, newVerifier, historyKey(3))
		verifies(t, fake, newVerifier, manifestKey)

		oldBody, oldDoc := mustBody(t, fake, historyKey(2)), mustBody(t, fake, historyKey(2)+manifestsig.KeySuffix)
		require.Error(t, newVerifier.Verify(oldBody, oldDoc), "the new key never signed the old generation")
	})

	t.Run("a rollback to a generation of the old key needs that key to be trusted", func(t *testing.T) {
		t.Parallel()

		fake := rotated(t)
		pub := newPublisher(t, fake, func(c *s3publish.Config) { c.Signer = newSigner })

		_, err := pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
		require.ErrorIs(t, err, s3publish.ErrUnverified)

		trusting := newPublisher(t, fake, func(c *s3publish.Config) {
			c.Signer = newSigner
			c.TrustedKeys = []manifestsig.PublicKey{oldSigner.Public(), newSigner.Public()}
		})

		res, err := trusting.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
		require.NoError(t, err)
		assert.True(t, res.Written)
		assert.Empty(t, res.Warnings)
		verifies(t, fake, newVerifier, manifestKey)
	})

	t.Run("a trusted key with the id of the signer must be the key of the signer", func(t *testing.T) {
		t.Parallel()

		other := oldSigner.Public()
		other.ID = newSigner.ID()

		cfg := testConfig()
		cfg.Signer = newSigner
		cfg.TrustedKeys = []manifestsig.PublicKey{other}

		_, err := s3publish.New(newFake(), &cfg)
		require.ErrorIs(t, err, s3publish.ErrConfig)

		cfg.TrustedKeys = []manifestsig.PublicKey{newSigner.Public(), oldSigner.Public()}

		_, err = s3publish.New(newFake(), &cfg)
		require.NoError(t, err)

		cfg.TrustedKeys = []manifestsig.PublicKey{oldSigner.Public(), oldSigner.Public()}

		_, err = s3publish.New(newFake(), &cfg)
		require.ErrorIs(t, err, s3publish.ErrConfig)
	})
}

func TestPublisher_SigningFirstAdoption(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	t.Run(
		"an unsigned manifest is not signed when nothing changes, a higher generation signs a new one",
		func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			objects := standardObjects(t, "a")

			_, err := newPublisher(t, fake, nil).Publish(t.Context(), s3publish.Request{Objects: objects})
			require.NoError(t, err)

			res, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: objects})
			require.NoError(t, err)
			assert.Len(t, res.Warnings, 2)
			assert.Empty(t, signedAnywhere(fake, verifier, mustBody(t, fake, manifestKey)))

			res, err = newPublisher(
				t,
				fake,
				sign,
			).Publish(t.Context(), s3publish.Request{Objects: objects, Generation: 2})
			require.NoError(t, err)
			assert.True(t, res.Written)
			verifies(t, fake, verifier, manifestKey)
			verifies(t, fake, verifier, historyKey(2))
		},
	)

	t.Run("an unsigned manifest that differs in its bytes is not signed when nothing changes", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		objects := standardObjects(t, "a")

		_, err := newPublisher(t, fake, nil).Publish(t.Context(), s3publish.Request{Objects: objects})
		require.NoError(t, err)

		// the same content in another form: a comment line the publisher does not write
		live := append([]byte("# written by hand\n"), mustBody(t, fake, manifestKey)...)
		fake.Seed(manifestKey, live)
		fake.Remove(historyKey(1))

		res, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: objects})
		require.NoError(t, err)
		assert.False(t, res.Changed)
		assert.Len(t, res.Warnings, 2)
		assert.Empty(t, signedAnywhere(fake, verifier, live))

		// a higher generation replaces it with a signed manifest
		res, err = newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: objects, Generation: 2})
		require.NoError(t, err)
		assert.True(t, res.Written)
		verifies(t, fake, verifier, manifestKey)
	})
}

func TestPublisher_SignatureDocumentRepair(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	t.Run("an entry with the digest and key id of the new signature and other bytes is replaced", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		pub := newPublisher(t, fake, sign)

		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		live := mustBody(t, fake, manifestKey)
		good := signer.Sign(live)
		bad := good
		bad.Signature = signer.Sign([]byte("other bytes")).Signature

		doc := manifestsig.Document{Version: manifestsig.DocumentVersion, Signatures: []manifestsig.Signature{bad}}
		text, err := doc.Marshal()
		require.NoError(t, err)

		fake.Seed(sigFile, text)
		require.Error(t, verifier.Verify(live, text))

		// the next generation replaces the stale entry of its own digest and signs the manifest it wrote
		_, err = pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a"), Generation: 2})
		require.NoError(t, err)
		verifies(t, fake, verifier, manifestKey)
	})

	t.Run("a document with a malformed entry is rewritten without it and keeps the good ones", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		pub := newPublisher(t, fake, sign)

		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		first := mustBody(t, fake, manifestKey)
		good := mustBody(t, fake, sigFile)

		// a second entry that breaks the format makes a reader reject the whole document
		var raw map[string]any
		require.NoError(t, json.Unmarshal(good, &raw))

		entries, ok := raw["signatures"].([]any)
		require.True(t, ok)

		bad := map[string]any{"algorithm": "ed25519", "keyId": "x", "manifestSha256": "zz"}
		raw["signatures"] = append(entries, bad)
		broken, err := json.Marshal(raw)
		require.NoError(t, err)

		fake.Seed(sigFile, broken)
		require.ErrorIs(t, verifier.Verify(first, broken), manifestsig.ErrMalformed)

		_, err = pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "b")})
		require.NoError(t, err)

		doc := mustBody(t, fake, sigFile)
		require.NoError(t, verifier.Verify(mustBody(t, fake, manifestKey), doc))
		require.NoError(t, verifier.Verify(first, doc), "the good entry of the replaced manifest was kept")
		assert.NotContains(t, string(doc), `"zz"`)
	})

	t.Run("stored entries never evict the new one", func(t *testing.T) {
		t.Parallel()

		fake := newFake()

		// a document of the most entries a reader accepts, by another key id, for other manifests
		stored := manifestsig.Document{Version: manifestsig.DocumentVersion}
		for i := range manifestsig.MaxSignatures {
			stored.Add(manifestsig.Signature{
				Algorithm: manifestsig.AlgorithmEd25519, KeyID: "other",
				ManifestSHA256: manifestsig.DigestOf([]byte{byte(i)}),
				Signature:      signer.Sign([]byte{byte(i)}).Signature,
			})
		}

		text, err := stored.Marshal()
		require.NoError(t, err)
		fake.Seed(sigFile, text)

		_, err = newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)
		verifies(t, fake, verifier, manifestKey)

		parsed, err := manifestsig.Parse(mustBody(t, fake, sigFile))
		require.NoError(t, err)
		assert.Len(t, parsed.Signatures, manifestsig.MaxSignatures)
	})
}
