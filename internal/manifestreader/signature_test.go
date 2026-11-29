package manifestreader_test

import (
	"bytes"
	"crypto/ed25519"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	sigKey   = manifestKey + manifestsig.KeySuffix
	idFirst  = "first"
	idSecond = "second"
)

// sigPair returns the key pair of a fixed seed: no key is committed.
func sigPair(seed byte) (ed25519.PublicKey, ed25519.PrivateKey) {
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))

	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok {
		panic("not an ed25519 key")
	}

	return pub, priv
}

// sigSigner is the signer of the key id with the seed.
func sigSigner(tb testing.TB, id string, seed byte) *manifestsig.Signer {
	tb.Helper()

	_, priv := sigPair(seed)
	text, err := manifestsig.EncodePrivateKey(priv)
	require.NoError(tb, err)

	signer, err := manifestsig.NewSigner(id, text)
	require.NoError(tb, err)

	return signer
}

// trusting is the option of a reader that trusts the first and second key.
func trusting(tb testing.TB) manifestreader.Option {
	tb.Helper()

	one, _ := sigPair(1)
	two, _ := sigPair(2)

	verifier, err := manifestsig.NewVerifier(
		manifestsig.PublicKey{ID: idFirst, Key: one}, manifestsig.PublicKey{ID: idSecond, Key: two},
	)
	require.NoError(tb, err)

	return manifestreader.WithSignatureVerifier(verifier)
}

// putSigned writes the objects, then the signature document, then the manifest of generation gen, as a publisher
// does, and returns the signatures it wrote (to be extended by the next publication).
func putSigned(
	tb testing.TB,
	store *fakeStore,
	signer *manifestsig.Signer,
	gen uint64,
	before []manifestsig.Signature,
	objs ...obj,
) []manifestsig.Signature {
	tb.Helper()

	for _, o := range objs {
		store.put(keyOf(tb, o), []byte(o.content))
	}

	raw := mustMarshal(tb, manifestOf(tb, gen, objs...))
	sigs := append(append([]manifestsig.Signature(nil), before...), signer.Sign(raw))

	putSigDoc(tb, store, sigs...)
	store.put(manifestKey, raw)

	return sigs
}

func putSigDoc(tb testing.TB, store *fakeStore, sigs ...manifestsig.Signature) {
	tb.Helper()

	doc := &manifestsig.Document{}
	for _, sig := range sigs {
		doc.Add(sig)
	}

	out, err := doc.Marshal()
	require.NoError(tb, err)

	store.put(sigKey, out)
}

func callsFor(calls []call, key string) []call {
	var out []call

	for _, c := range calls {
		if c.Key == key {
			out = append(out, c)
		}
	}

	return out
}

// sigETag is the ETag the reader holds for the signature object as it is now: empty when there is none.
func sigETag(store *fakeStore) string {
	store.mu.Lock()
	defer store.mu.Unlock()

	return store.etags[sigKey]
}

func rejections(rdr *rig) map[string]uint64 {
	out := map[string]uint64{}
	for _, count := range rdr.reader.Status().Rejections {
		out[count.Reason] = count.Count
	}

	return out
}

func TestReader_SignatureVerification(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	signer := sigSigner(t, idFirst, 1)

	tests := []struct {
		arrange    func(t *testing.T, store *fakeStore)
		name       string
		wantReason string
		wantObject bool
	}{
		{
			name: "signed by a trusted key",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				putSigned(t, s, signer, 1, nil, alpha)
			},
			wantObject: true,
		},
		{
			name: "signed by the second trusted key",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				putSigned(t, s, sigSigner(t, idSecond, 2), 1, nil, alpha)
			},
			wantObject: true,
		},
		{
			name: "no signature object",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				publish(t, s, 1, alpha)
			},
			wantReason: manifestreader.ReasonSignatureMissing,
		},
		{
			name: "an empty signature object",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				publish(t, s, 1, alpha)
				s.put(sigKey, []byte{})
			},
			wantReason: manifestreader.ReasonSignatureMissing,
		},
		{
			name: "a malformed signature object",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				publish(t, s, 1, alpha)
				s.put(sigKey, []byte("{not json"))
			},
			wantReason: manifestreader.ReasonSignatureMalformed,
		},
		{
			name: "a signature object over its limit",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				publish(t, s, 1, alpha)
				s.put(sigKey, []byte(strings.Repeat(" ", manifestsig.MaxDocumentBytes+1)))
			},
			wantReason: manifestreader.ReasonSignatureMalformed,
		},
		{
			name: "a signature for other bytes",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				publish(t, s, 1, alpha)
				putSigDoc(t, s, signer.Sign([]byte("another manifest")))
			},
			wantReason: manifestreader.ReasonSignatureMismatch,
		},
		{
			name: "an unknown key id",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				putSigned(t, s, sigSigner(t, "stranger", 1), 1, nil, alpha)
			},
			wantReason: manifestreader.ReasonSignatureUnknownKey,
		},
		{
			name: "a trusted key id with another private key",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				putSigned(t, s, sigSigner(t, idFirst, 9), 1, nil, alpha)
			},
			wantReason: manifestreader.ReasonSignatureInvalid,
		},
		{
			name: "a manifest changed after it was signed",
			arrange: func(t *testing.T, s *fakeStore) {
				t.Helper()

				putSigned(t, s, signer, 1, nil, alpha)
				s.put(manifestKey, append([]byte("# edited\n"), s.objects[manifestKey]...))
			},
			wantReason: manifestreader.ReasonSignatureMismatch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			tt.arrange(t, store)

			rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))
			status := rdr.reader.Status()
			snap := rdr.snapshot()

			if tt.wantObject {
				assert.Equal(t, accepted(1, 1), status.Manifest)
				assert.Equal(t, snapOf(1, allOK(t, alpha)), snap)
				assert.Empty(t, rejections(rdr))

				return
			}

			assert.Equal(t, manifestreader.OutcomeInvalid, status.Manifest.Outcome)
			assert.Equal(t, tt.wantReason, status.Manifest.Reason)
			assert.Equal(t, map[string]uint64{tt.wantReason: 1}, rejections(rdr))
			assert.Nil(t, snap, "nothing is served from a manifest that failed")
			assert.Zero(t, status.Counts.OK)
		})
	}
}

func TestReader_SignatureRejectionKeepsLastKnownGood(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}
	signer := sigSigner(t, idFirst, 1)

	tests := []struct {
		name       string
		next       func(t *testing.T, store *fakeStore)
		wantReason string
	}{
		{
			name: "an unsigned manifest",
			next: func(t *testing.T, s *fakeStore) {
				t.Helper()

				publish(t, s, 2, alpha2)
				s.remove(sigKey)
			},
			wantReason: manifestreader.ReasonSignatureMissing,
		},
		{
			name: "a tampered manifest under the old signature",
			next: func(t *testing.T, s *fakeStore) {
				t.Helper()

				s.put(keyOf(t, alpha2), []byte(alpha2.content))
				s.put(manifestKey, mustMarshal(t, manifestOf(t, 2, alpha2)))
			},
			wantReason: manifestreader.ReasonSignatureMismatch,
		},
		{
			name: "a signature by an untrusted key",
			next: func(t *testing.T, s *fakeStore) {
				t.Helper()

				putSigned(t, s, sigSigner(t, "stranger", 3), 2, nil, alpha2)
			},
			wantReason: manifestreader.ReasonSignatureUnknownKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			putSigned(t, store, signer, 1, nil, alpha)

			rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))
			require.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())

			tt.next(t, store)
			rdr.round()

			status := rdr.reader.Status()
			assert.Equal(t, manifestreader.OutcomeInvalid, status.Manifest.Outcome)
			assert.Equal(t, tt.wantReason, status.Manifest.Reason)
			assert.Equal(t, uint64(1), status.Manifest.Generation, "the held generation is kept")
			assert.Equal(t, 1, status.Counts.OK, "the held content is kept")
			assert.Equal(t, map[string]uint64{tt.wantReason: 1}, rejections(rdr))
			assert.Nil(t, rdr.snapshot())

			// the same bytes are not read, nor rejected, again; the signature is looked at while the rejection stands
			again := rdr.round()
			assert.Equal(t, []call{manifestCall(manifestETag(store)), {Key: sigKey, ETag: sigETag(store)}}, again)
			assert.Equal(t, map[string]uint64{tt.wantReason: 1}, rejections(rdr))
		})
	}
}

func TestReader_SignatureOrderOfWrites(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}
	signer := sigSigner(t, idFirst, 1)

	t.Run("the signature is written first: no round sees a rejection", func(t *testing.T) {
		t.Parallel()

		store := newFakeStore()
		before := putSigned(t, store, signer, 1, nil, alpha)
		rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))
		require.NotNil(t, rdr.snapshot())

		held := manifestETag(store)

		// the publisher wrote the signature document of generation 2 and not its manifest yet
		next := mustMarshal(t, manifestOf(t, 2, alpha2))
		store.put(keyOf(t, alpha2), []byte(alpha2.content))
		putSigDoc(t, store, append(before, signer.Sign(next))...)

		assert.Equal(t, []call{manifestCall(held)}, rdr.round(), "the manifest is unchanged: the signature is not read")
		assert.Nil(t, rdr.snapshot())
		assert.Equal(t, manifestreader.OutcomeAccepted, rdr.reader.Status().Manifest.Outcome)

		store.put(manifestKey, next)

		calls := rdr.round()
		assert.Equal(t, []call{manifestCall(held)}, callsFor(calls, manifestKey))
		assert.Len(t, callsFor(calls, sigKey), 1, "a new manifest is read with its signature")
		assert.Equal(t, snapOf(2, allOK(t, alpha2)), rdr.snapshot())
		assert.Empty(t, rejections(rdr), "no round was rejected")
	})

	t.Run("a manifest that failed is verified again when only the signature changes", func(t *testing.T) {
		t.Parallel()

		store := newFakeStore()
		before := putSigned(t, store, signer, 1, nil, alpha)
		rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))
		require.NotNil(t, rdr.snapshot())

		// the wrong order: the manifest of generation 2 is there, the signature document is still the old one
		next := mustMarshal(t, manifestOf(t, 2, alpha2))
		store.put(keyOf(t, alpha2), []byte(alpha2.content))
		store.put(manifestKey, next)
		rdr.round()
		require.Equal(t, manifestreader.ReasonSignatureMismatch, rdr.reader.Status().Manifest.Reason)

		rejectedETag := manifestETag(store)
		oldSig := etagOf(store.objects[sigKey])
		putSigDoc(t, store, append(before, signer.Sign(next))...)

		calls := rdr.round()
		assert.Equal(
			t,
			[]call{manifestCall(rejectedETag)},
			callsFor(calls, manifestKey),
			"the manifest tag is unchanged",
		)
		assert.Equal(
			t,
			[]call{{Key: sigKey, ETag: oldSig}},
			callsFor(calls, sigKey),
			"the signature is read conditionally",
		)
		assert.Equal(t, snapOf(2, allOK(t, alpha2)), rdr.snapshot())
		assert.Equal(t, accepted(2, 1), rdr.reader.Status().Manifest)

		assert.Equal(t, []call{manifestCall(rejectedETag)}, rdr.round(), "accepted: the steady state is one request")
	})

	t.Run("a signature that is still wrong costs one conditional request and no new rejection", func(t *testing.T) {
		t.Parallel()

		store := newFakeStore()
		publish(t, store, 1, alpha)
		rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))
		require.Equal(t, manifestreader.ReasonSignatureMissing, rdr.reader.Status().Manifest.Reason)

		for range 3 {
			assert.Equal(
				t,
				[]call{manifestCall(manifestETag(store)), {Key: sigKey}},
				rdr.round(),
				"the missing object is asked for again",
			)
		}

		store.put(sigKey, []byte("{}"))
		rdr.round()
		assert.Equal(t, manifestreader.ReasonSignatureMalformed, rdr.reader.Status().Manifest.Reason)

		putSigDoc(t, store, signer.Sign(mustMarshal(t, manifestOf(t, 1, alpha))))
		rdr.round()

		assert.Equal(t, accepted(1, 1), rdr.reader.Status().Manifest)
		assert.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())
	})
}

func TestReader_SignatureOffPathRequestsNothing(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}

	tests := []struct {
		start func(t *testing.T, store *fakeStore)
		name  string
	}{
		{
			name: "a signed publication",
			start: func(t *testing.T, s *fakeStore) {
				t.Helper()

				putSigned(t, s, sigSigner(t, idFirst, 1), 1, nil, alpha)
			},
		},
		{name: "an unsigned publication", start: func(t *testing.T, s *fakeStore) {
			t.Helper()

			publish(t, s, 1, alpha)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			tt.start(t, store)

			rdr := startRig(t, store, &manifestreader.Config{})
			all := store.takeCalls()

			assert.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())

			publish(t, store, 2, alpha2)

			all = append(all, rdr.round()...)
			all = append(all, rdr.round()...)

			assert.Equal(t, snapOf(2, allOK(t, alpha2)), rdr.snapshot())
			assert.Equal(t, accepted(2, 1), rdr.reader.Status().Manifest)
			assert.Len(t, all, 5, "the cold round (manifest, object), the update (manifest, object) and a quiet poll")
			assert.Empty(t, callsFor(all, sigKey), "the signature object is never requested")
		})
	}
}

func TestReader_SignatureSteadyStateCost(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	store := newFakeStore()
	putSigned(t, store, sigSigner(t, idFirst, 1), 1, nil, alpha)

	rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))

	assert.Len(t, callsFor(store.takeCalls(), sigKey), 1, "a new manifest is read with its signature, once")

	for range 3 {
		assert.Equal(t, []call{manifestCall(manifestETag(store))}, rdr.round())
	}
}

func TestReader_SignatureRequestFailure(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	store := newFakeStore()
	putSigned(t, store, sigSigner(t, idFirst, 1), 1, nil, alpha)
	store.failNext(
		sigKey,
		&manifestreader.FetchError{Err: errCause, Reason: manifestreader.ReasonError, Retryable: true},
	)

	rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))

	status := rdr.reader.Status()
	assert.Equal(t, manifestreader.PollError, status.Poll.Result)
	assert.Equal(t, manifestreader.ReasonError, status.Poll.Reason)
	assert.Equal(t, manifestreader.OutcomeNone, status.Manifest.Outcome, "not rejected: not decided")
	assert.Empty(t, rejections(rdr))
	assert.Nil(t, rdr.snapshot())

	calls := rdr.round()
	assert.Equal(t, []call{manifestCall("")}, callsFor(calls, manifestKey), "the manifest is read again, whole")
	assert.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())
	assert.Equal(t, accepted(1, 1), rdr.reader.Status().Manifest)
}

func TestReader_SignatureRotation(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	alpha2 := obj{name: nameAlpha, content: contentAlphaChanged}
	store := newFakeStore()
	before := putSigned(t, store, sigSigner(t, idFirst, 1), 1, nil, alpha)

	rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))
	require.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())

	putSigned(t, store, sigSigner(t, idSecond, 2), 2, before, alpha2)
	rdr.round()

	assert.Equal(t, snapOf(2, allOK(t, alpha2)), rdr.snapshot(), "the new key is trusted next to the old one")
	assert.Empty(t, rejections(rdr))
}

func TestReader_SignatureOfARestoredManifest(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	raw := mustMarshal(t, manifestOf(t, 1, alpha))
	tampered := mustMarshal(t, manifestOf(t, 2, alpha))
	good := sigDocBytes(t, sigSigner(t, idFirst, 1).Sign(raw))
	other := sigDocBytes(t, sigSigner(t, idFirst, 1).Sign(tampered))
	gone := sigDocBytes(t, sigSigner(t, "retired", 9).Sign(raw))
	forged := sigDocBytes(t, sigSigner(t, idFirst, 7).Sign(raw))

	tests := []struct {
		wantReasons map[string]uint64
		name        string
		manifest    []byte
		signature   []byte
		noVerifier  bool
		wantServed  bool
	}{
		{name: "a valid pair is served offline", manifest: raw, signature: good, wantServed: true},
		{
			name: "a tampered manifest is refused", manifest: tampered, signature: good,
			wantReasons: map[string]uint64{manifestreader.ReasonSignatureMismatch: 1},
		},
		{
			name: "a signature for other bytes is refused", manifest: raw, signature: other,
			wantReasons: map[string]uint64{manifestreader.ReasonSignatureMismatch: 1},
		},
		{
			name: "a key that is not trusted any more is refused", manifest: raw, signature: gone,
			wantReasons: map[string]uint64{manifestreader.ReasonSignatureUnknownKey: 1},
		},
		{
			name: "a forged signature under a trusted id is refused", manifest: raw, signature: forged,
			wantReasons: map[string]uint64{manifestreader.ReasonSignatureInvalid: 1},
		},
		{
			name: "a state without a signature is refused", manifest: raw,
			wantReasons: map[string]uint64{manifestreader.ReasonSignatureMissing: 1},
		},
		{
			name: "a garbled signature document is refused", manifest: raw, signature: []byte("{"),
			wantReasons: map[string]uint64{manifestreader.ReasonSignatureMalformed: 1},
		},
		{name: "verification off: served without a signature", manifest: raw, noVerifier: true, wantServed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hooks := manifestreader.Hooks{Restore: func() (*manifestreader.Restored, error) {
				return &manifestreader.Restored{
					ETag: etagOf(tt.manifest), Manifest: tt.manifest, Signature: tt.signature,
					Objects: [][]byte{[]byte(alpha.content)},
				}, nil
			}}

			opts := []manifestreader.Option{manifestreader.WithHooks(hooks)}
			if !tt.noVerifier {
				opts = append(opts, trusting(t))
			}

			// the store is empty: the restored state is all there is
			store := newFakeStore()
			rdr := launchRig(t, store, &manifestreader.Config{DisableJitter: true}, opts...)
			rdr.settle()

			if tt.wantServed {
				assert.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())
			} else {
				assert.Nil(t, rdr.snapshot(), "nothing is served")
			}

			wantReasons := tt.wantReasons
			if wantReasons == nil {
				wantReasons = map[string]uint64{}
			}

			assert.Equal(t, wantReasons, rejections(rdr))
		})
	}
}

func TestReader_SignatureIsHandedToSave(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}

	tests := []struct {
		name       string
		noVerifier bool
		wantSig    bool
	}{
		{name: "verification on: the verifying document is saved", wantSig: true},
		{name: "verification off: none", noVerifier: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			putSigned(t, store, sigSigner(t, idFirst, 1), 1, nil, alpha)

			saved := make(chan manifestreader.Persist, 4)
			hooks := manifestreader.Hooks{Save: func(p manifestreader.Persist) { saved <- p }}
			opts := []manifestreader.Option{manifestreader.WithHooks(hooks)}

			if !tt.noVerifier {
				opts = append(opts, trusting(t))
			}

			rdr := launchRig(t, store, &manifestreader.Config{DisableJitter: true}, opts...)
			rdr.settle()

			persist := <-saved

			var want []byte

			if tt.wantSig {
				store.mu.Lock()
				want = bytes.Clone(store.objects[sigKey])
				store.mu.Unlock()
			}

			assert.Equal(t, want, persist.Signature)
		})
	}
}

func sigDocBytes(tb testing.TB, sigs ...manifestsig.Signature) []byte {
	tb.Helper()

	doc := &manifestsig.Document{}
	for _, sig := range sigs {
		doc.Add(sig)
	}

	out, err := doc.Marshal()
	require.NoError(tb, err)

	return out
}

// TestReader_SignatureRequestFailureOnAConditionalPoll: the manifest is held rejected for a missing signature and the
// next poll finds it unchanged (304) while the signature object cannot be read. That is a failed poll with its
// backoff, not "not modified"; the manifest stays rejected, and a signature that arrives later is verified.
func TestReader_SignatureRequestFailureOnAConditionalPoll(t *testing.T) {
	t.Parallel()

	alpha := obj{name: nameAlpha, content: contentAlphaFirst}
	signer := sigSigner(t, idFirst, 1)

	tests := []struct {
		err           error
		name          string
		wantReason    string
		wantResult    string
		wantThrottled bool
	}{
		{
			name: "a store error", wantResult: manifestreader.PollError, wantReason: manifestreader.ReasonError,
			err: &manifestreader.FetchError{Err: errCause, Reason: manifestreader.ReasonError, Retryable: true},
		},
		{
			name: "a throttle", wantResult: manifestreader.PollError, wantReason: manifestreader.ReasonError,
			wantThrottled: true,
			err: &manifestreader.FetchError{
				Err: errCause, Reason: manifestreader.ReasonError, Retryable: true, Throttled: true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			manifest := publish(t, store, 1, alpha)
			rdr := startRig(t, store, &manifestreader.Config{}, trusting(t))
			require.Equal(t, manifestreader.ReasonSignatureMissing, rdr.reader.Status().Manifest.Reason)
			require.Zero(t, rdr.reader.Status().Backoff.Failures)

			store.failNext(sigKey, tt.err)

			calls := rdr.round()
			assert.Equal(t, []call{manifestCall(manifestETag(store)), {Key: sigKey}}, calls)

			status := rdr.reader.Status()
			assert.Equal(t, tt.wantResult, status.Poll.Result)
			assert.Equal(t, tt.wantReason, status.Poll.Reason)
			assert.Equal(t, 1, status.Backoff.Failures, "the failed poll backs off")
			assert.Equal(t, tt.wantThrottled, status.Backoff.Throttled)
			assert.Equal(t, manifestreader.ReasonSignatureMissing, status.Manifest.Reason, "still rejected")
			assert.Nil(t, rdr.snapshot())

			// the store recovers and the signature is there: the next poll accepts the manifest
			putSigDoc(t, store, signer.Sign(mustMarshal(t, manifest)))
			rdr.round()

			status = rdr.reader.Status()
			assert.Equal(t, manifestreader.PollUpdated, status.Poll.Result)
			assert.Zero(t, status.Backoff.Failures)
			assert.Equal(t, accepted(1, 1), status.Manifest)
			assert.Equal(t, snapOf(1, allOK(t, alpha)), rdr.snapshot())
		})
	}
}
