package s3publish_test

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/testhelpers/s3fake"
)

const (
	signKeyID = "release"
	sigFile   = manifestKey + manifestsig.KeySuffix
)

func signKeys(t *testing.T) (*manifestsig.Signer, *manifestsig.Verifier) {
	t.Helper()

	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	text, err := manifestsig.EncodePrivateKey(priv)
	require.NoError(t, err)

	signer, err := manifestsig.NewSigner(signKeyID, text)
	require.NoError(t, err)

	pub, ok := priv.Public().(ed25519.PublicKey)
	require.True(t, ok)

	verifier, err := manifestsig.NewVerifier(manifestsig.PublicKey{ID: signKeyID, Key: pub})
	require.NoError(t, err)

	return signer, verifier
}

// verifies reports that the signature object at key + ".sig" holds a signature of the exact bytes at key.
func verifies(t *testing.T, fake *s3fake.Fake, verifier *manifestsig.Verifier, key string) {
	t.Helper()

	body, found := fake.Body(key)
	require.True(t, found, "%s exists", key)

	doc, found := fake.Body(manifestsig.KeyFor(key))
	require.True(t, found, "%s exists", manifestsig.KeyFor(key))
	require.NoError(t, verifier.Verify(body, doc))
}

func indexOf(calls []string, prefix string) int {
	return slices.IndexFunc(calls, func(call string) bool { return strings.HasPrefix(call, prefix) })
}

func TestPublisher_Signing(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	t.Run("publish writes the signature before the manifest", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		pub := newPublisher(t, fake, sign)

		res, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)
		assert.True(t, res.Written)

		calls := fake.Calls()
		first, second := indexOf(calls, "PUT "+sigFile+" create"), indexOf(calls, "PUT "+manifestKey+" create")
		assert.Positive(t, first, "the signature is written")
		assert.Greater(t, second, first, "the manifest comes after its signature: %v", calls)

		verifies(t, fake, verifier, manifestKey)
		verifies(t, fake, verifier, historyKey(1))
		fake.AssertConsistent(t)
	})

	t.Run("a second publication keeps the signature of the manifest it replaces", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		pub := newPublisher(t, fake, sign)

		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		first, _ := fake.Body(manifestKey)

		_, err = pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "b")})
		require.NoError(t, err)

		doc, _ := fake.Body(sigFile)
		parsed, err := manifestsig.Parse(doc)
		require.NoError(t, err)
		assert.Len(t, parsed.Signatures, 2)
		require.NoError(t, verifier.Verify(first, doc), "a reader that still holds generation 1 finds its signature")
		verifies(t, fake, verifier, manifestKey)
		assert.Equal(t, 2, bytes.Count(doc, []byte(`"keyId"`)))
	})

	t.Run("no signer writes no signature object", func(t *testing.T) {
		t.Parallel()

		fake := newFake()

		_, err := newPublisher(t, fake, nil).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		for _, key := range fake.Keys() {
			assert.False(t, strings.HasSuffix(key, manifestsig.KeySuffix), key)
		}

		assert.Equal(t, -1, indexOf(fake.Calls(), "GET "+sigFile))
	})

	t.Run("a dry run writes nothing", func(t *testing.T) {
		t.Parallel()

		fake := newFake()

		_, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{
			Objects: standardObjects(t, "a"), DryRun: true,
		})
		require.NoError(t, err)
		assert.Empty(t, fake.Keys())
	})

	t.Run("a publication with no change signs nothing, a higher generation does", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		objects := standardObjects(t, "a")

		_, err := newPublisher(t, fake, nil).Publish(t.Context(), s3publish.Request{Objects: objects})
		require.NoError(t, err)

		_, found := fake.Body(sigFile)
		require.False(t, found)

		res, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: objects})
		require.NoError(t, err)
		assert.False(t, res.Changed)
		assert.NotEmpty(t, res.Warnings)
		assert.Empty(t, signedAnywhere(fake, verifier, mustBody(t, fake, manifestKey)))

		res, err = newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: objects, Generation: 2})
		require.NoError(t, err)
		assert.True(t, res.Written)
		verifies(t, fake, verifier, manifestKey)
		verifies(t, fake, verifier, historyKey(2))
	})

	t.Run("a stored document with a huge foreign entry still yields a document a reader accepts", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		fake.Seed(sigFile, foreignDoc(t, 1, 65000))

		_, err := manifestsig.Parse(mustBody(t, fake, sigFile))
		require.NoError(t, err, "the stored document is within the parse limit")

		_, err = newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)
		verifies(t, fake, verifier, manifestKey)
		verifies(t, fake, verifier, historyKey(1))
		assertDocumentWithinLimit(t, fake)
	})

	t.Run("a window full of maximum size foreign entries yields a document a reader accepts", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		fake.Seed(sigFile, foreignDoc(t, manifestsig.MaxSignatures-1, 9100))

		pub := newPublisher(t, fake, sign)

		for _, label := range []string{"a", "b", "c"} {
			_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, label)})
			require.NoError(t, err)
			verifies(t, fake, verifier, manifestKey)
			assertDocumentWithinLimit(t, fake)
		}
	})

	t.Run("a stored entry with oversize fields is not carried when the document is rewritten", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		fake.Seed(
			sigFile,
			bytes.Replace(foreignDoc(t, 1, 5000), []byte(`"signatures":[`), []byte(`"signatures":[7,`), 1),
		)

		_, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)
		verifies(t, fake, verifier, manifestKey)

		parsed, err := manifestsig.Parse(mustBody(t, fake, sigFile))
		require.NoError(t, err)
		assert.Len(t, parsed.Signatures, 1)
	})

	t.Run("a warning names a generation taken from the live manifest only when none was requested", func(t *testing.T) {
		t.Parallel()

		for _, requested := range []uint64{0, 100} {
			fake := newFake()

			_, err := newPublisher(
				t,
				fake,
				nil,
			).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
			require.NoError(t, err)

			res, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{
				Objects: standardObjects(t, "b"), Generation: requested,
			})
			require.NoError(t, err)

			taken := slices.ContainsFunc(
				res.Warnings,
				func(w string) bool { return strings.Contains(w, "was taken from") },
			)
			assert.Equal(t, requested == 0, taken, "requested %d: %v", requested, res.Warnings)
		}
	})

	t.Run("a malformed signature object is replaced", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		fake.Seed(sigFile, []byte("garbage"))

		_, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)
		verifies(t, fake, verifier, manifestKey)
	})
}

// TestPublisher_SigningLiveEntry: manifest writes that fail after the signature was written leave the signature of
// the live manifest in the document, whatever the count or byte bounds.
func TestPublisher_SigningLiveEntry(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	for _, size := range []int{0, 9100} {
		fake := newFake()
		if size > 0 {
			fake.Seed(sigFile, foreignDoc(t, manifestsig.MaxSignatures-1, size))
		}

		pub := newPublisher(t, fake, sign)
		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "live")})
		require.NoError(t, err)

		live := mustBody(t, fake, manifestKey)

		fake.Before = func(call string) error {
			if strings.HasPrefix(call, "PUT "+manifestKey+" ") {
				return s3fake.APIError("InternalError")
			}

			return nil
		}

		for attempt := range 2 * manifestsig.MaxSignatures {
			_, err = pub.Publish(
				t.Context(),
				s3publish.Request{Objects: standardObjects(t, "try"+strconv.Itoa(attempt))},
			)
			require.Error(t, err)
			require.NoError(
				t,
				verifier.Verify(live, mustBody(t, fake, sigFile)),
				"size %d, attempt %d",
				size,
				attempt,
			)
			assertDocumentWithinLimit(t, fake)
		}

		assert.Equal(t, live, mustBody(t, fake, manifestKey))
	}
}

func TestPublisher_SigningRollbackAndPromote(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	t.Run("rollback signs the generation it writes", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		pub := newPublisher(t, fake, sign)

		for _, label := range []string{"a", "b"} {
			_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, label)})
			require.NoError(t, err)
		}

		before, _ := fake.Body(manifestKey)

		res, err := pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})
		require.NoError(t, err)
		assert.Equal(t, uint64(3), res.Generation)

		after, _ := fake.Body(manifestKey)
		assert.NotEqual(t, before, after)
		verifies(t, fake, verifier, manifestKey)
		verifies(t, fake, verifier, historyKey(3))
		verifies(t, fake, verifier, historyKey(1))
		fake.AssertConsistent(t)
	})

	t.Run("promote signs the manifest of the target channel", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		canary := newPublisher(t, fake, func(c *s3publish.Config) { c.Channel = canaryChannel; c.Signer = signer })

		_, err := canary.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.NoError(t, err)

		stable := newPublisher(t, fake, sign)
		res, err := stable.Promote(t.Context(), s3publish.PromoteRequest{From: canaryChannel, CreateTarget: true})
		require.NoError(t, err)
		assert.True(t, res.Written)

		verifies(t, fake, verifier, manifestKey)
		verifies(t, fake, verifier, canaryKey)
		verifies(t, fake, verifier, historyKey(1))
	})
}

func TestPublisher_SigningFailures(t *testing.T) {
	t.Parallel()

	signer, _ := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	tests := []struct {
		wantErr      error
		before       func(call string) error
		name         string
		wantManifest bool
	}{
		{
			name: "a lost conditional write is retried",
			before: func() func(string) error {
				failed := false

				return func(call string) error {
					if strings.HasPrefix(call, "PUT "+sigFile) && !failed {
						failed = true

						return s3fake.APIError("PreconditionFailed")
					}

					return nil
				}
			}(),
			wantManifest: true,
		},
		{
			name: "a signature write that always loses is a conflict, and the manifest is not written",
			before: func(call string) error {
				if strings.HasPrefix(call, "PUT "+sigFile) {
					return s3fake.APIError("PreconditionFailed")
				}

				return nil
			},
			wantErr: s3publish.ErrConflict,
		},
		{
			name: "a signature read that fails",
			before: func(call string) error {
				if call == "GET "+sigFile {
					return s3fake.APIError("InternalError")
				}

				return nil
			},
			wantErr: s3publish.ErrSignature,
		},
		{
			name: "a signature write that fails",
			before: func(call string) error {
				if strings.HasPrefix(call, "PUT "+sigFile) {
					return s3fake.APIError("InternalError")
				}

				return nil
			},
			wantErr: s3publish.ErrSignature,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.Before = tt.before

			_, err := newPublisher(
				t,
				fake,
				sign,
			).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			_, found := fake.Body(manifestKey)
			assert.Equal(t, tt.wantManifest, found)
		})
	}
}

// TestPublisher_SigningRacingPublishers: publishers that write the same manifest key at once, a publication racing
// a rollback among them. Whatever order the writes take, the manifest that is live afterwards has a signature of
// its exact bytes in the document (the signature is written before the manifest, and by a conditional write that
// merges, never drops, an entry).
func TestPublisher_SigningRacingPublishers(t *testing.T) {
	t.Parallel()

	signer, verifier := signKeys(t)
	sign := func(c *s3publish.Config) { c.Signer = signer }

	fake := newFake()

	_, err := newPublisher(t, fake, sign).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "seed")})
	require.NoError(t, err)

	const racers = 6

	var group sync.WaitGroup

	pubs := make([]*s3publish.Publisher, racers)
	requests := make([]s3publish.Request, racers)

	for i := range pubs {
		pubs[i] = newPublisher(t, fake, sign)
		requests[i] = s3publish.Request{Objects: standardObjects(t, "r"+strconv.Itoa(i))}
	}

	for i, pub := range pubs {
		group.Go(func() {
			if i == racers-1 {
				// a rollback of the first generation, racing the publications
				_, _ = pub.Rollback(t.Context(), s3publish.RollbackRequest{To: 1})

				return
			}

			// a conflict is an allowed outcome of a race: the invariant is about what is live
			_, _ = pub.Publish(t.Context(), requests[i])
		})
	}

	group.Wait()

	verifies(t, fake, verifier, manifestKey)
	fake.AssertConsistent(t)
}

// foreignDoc is a compact signature document that Parse accepts, with count entries of a key nobody trusts whose
// algorithm is size bytes long.
func foreignDoc(t *testing.T, count, size int) []byte {
	t.Helper()

	sigs := make([]manifestsig.Signature, 0, count)

	for i := range count {
		sigs = append(sigs, manifestsig.Signature{
			Algorithm:      strings.Repeat("x", size),
			KeyID:          "foreign",
			ManifestSHA256: manifestsig.DigestOf([]byte(strconv.Itoa(i))),
			Signature:      base64.StdEncoding.EncodeToString(make([]byte, ed25519.SignatureSize)),
		})
	}

	out, err := json.Marshal(manifestsig.Document{Version: manifestsig.DocumentVersion, Signatures: sigs})
	require.NoError(t, err)
	require.LessOrEqual(t, len(out), manifestsig.MaxDocumentBytes)

	return out
}

// assertDocumentWithinLimit checks that the signature object of the live manifest is one a reader parses.
func assertDocumentWithinLimit(t *testing.T, fake *s3fake.Fake) {
	t.Helper()

	data := mustBody(t, fake, sigFile)
	assert.LessOrEqual(t, len(data), manifestsig.MaxDocumentBytes)

	_, err := manifestsig.Parse(data)
	require.NoError(t, err)
}
