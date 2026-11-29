package s3publish_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/testhelpers/s3fake"
)

// rollbackCase is one row of TestPublisher_Rollback.
type rollbackCase struct {
	prepare        func(f *s3fake.Fake)
	hook           func(f *s3fake.Fake, call string) error
	mutate         func(*s3publish.Config)
	wantErr        error
	wantCalls      func(etag string) []string
	name           string
	wantErrText    string
	wantSkipped    []string
	publishes      []string
	request        s3publish.RollbackRequest
	wantGeneration uint64
	wantChanged    bool
	// wantLiveReplaced says that another writer replaced the live manifest, so it is not the one read.
	wantLiveReplaced bool
	wantWritten      bool
	wantObjects      int
}

func TestPublisher_Rollback(t *testing.T) {
	t.Parallel()

	keys := newHistoryKeys(t)
	unavailable := s3fake.APIError("ServiceUnavailable")
	headBoth := []string{"HEAD " + keys.flagsA, "HEAD " + keys.setsKey}

	// corrupted is the first flag object with one byte changed: same size, other checksum.
	original := flagsBody(t, "a")
	corrupted := append([]byte{}, original...)
	corrupted[len(corrupted)-2] ^= 0x01

	tests := []rollbackCase{
		{
			name: "restores the first generation as a new higher one", request: s3publish.RollbackRequest{To: 1},
			wantGeneration: 3, wantChanged: true, wantWritten: true, wantObjects: 2,
			wantCalls: func(etag string) []string {
				return append(append([]string{"GET " + manifestKey, "GET " + historyKey(1)}, headBoth...),
					"GET "+historyKey(2), "PUT "+manifestKey+" if-match="+etag, "PUT "+historyKey(3)+" create")
			},
		},
		{
			name: "an explicit generation", request: s3publish.RollbackRequest{To: 1, Generation: 10},
			wantGeneration: 10, wantChanged: true, wantWritten: true, wantObjects: 2,
		},
		{
			name:           "dry run reads and checks and writes nothing",
			request:        s3publish.RollbackRequest{To: 1, DryRun: true},
			wantGeneration: 3,
			wantChanged:    true,
			wantObjects:    2,
			wantCalls: func(string) []string {
				return append([]string{"GET " + manifestKey, "GET " + historyKey(1)}, headBoth...)
			},
		},
		{
			name: "the target is the current generation: no change", request: s3publish.RollbackRequest{To: 2},
			wantGeneration: 2, wantObjects: 2,
			wantCalls: func(string) []string {
				return []string{
					"GET " + manifestKey, "GET " + historyKey(2),
					"HEAD " + keys.flagsB, "HEAD " + keys.setsKey, "GET " + historyKey(2),
				}
			},
		},
		{
			name: "an older generation with the current content: no change", publishes: []string{"a", "b", "a"},
			request: s3publish.RollbackRequest{To: 1}, wantGeneration: 3, wantObjects: 2,
		},
		{
			name: "generation 0 is refused", request: s3publish.RollbackRequest{To: 0}, wantErr: s3publish.ErrInvalid,
			wantCalls: func(string) []string { return nil },
		},
		{
			name:      "a target above the current generation",
			request:   s3publish.RollbackRequest{To: 3},
			wantErr:   s3publish.ErrGeneration,
			wantCalls: func(string) []string { return []string{"GET " + manifestKey} },
		},
		{
			name:    "an explicit generation that does not increase",
			request: s3publish.RollbackRequest{To: 1, Generation: 2},
			wantErr: s3publish.ErrGeneration,
		},
		{
			name:      "no manifest in the bucket",
			request:   s3publish.RollbackRequest{To: 1},
			publishes: []string{},
			wantErr:   s3publish.ErrNoManifest,
			wantCalls: func(string) []string { return []string{"GET " + manifestKey} },
		},
		{
			name: "no history copy of the generation", request: s3publish.RollbackRequest{To: 1},
			prepare: func(fake *s3fake.Fake) { fake.Remove(historyKey(1)) },
			wantErr: s3publish.ErrNoHistory, wantErrText: historyKey(1),
			wantCalls: func(string) []string { return []string{"GET " + manifestKey, "GET " + historyKey(1)} },
		},
		{
			name: "a history copy that does not decode", request: s3publish.RollbackRequest{To: 1},
			prepare: func(fake *s3fake.Fake) { fake.Seed(historyKey(1), []byte("{not a manifest")) },
			wantErr: s3publish.ErrHistoryCorrupt, wantErrText: historyKey(1),
		},
		{
			name: "a history copy of another generation", request: s3publish.RollbackRequest{To: 1},
			prepare: func(fake *s3fake.Fake) {
				body, _ := fake.Body(historyKey(2))
				fake.Seed(historyKey(1), body)
			},
			wantErr: s3publish.ErrHistoryCorrupt, wantErrText: "generation 2, want channel \"stable\" generation 1",
		},
		{
			name: "a history copy of another channel", request: s3publish.RollbackRequest{To: 1},
			prepare: func(fake *s3fake.Fake) {
				body, _ := fake.Body(historyKey(1))
				manifest, _, err := controlplane.UnmarshalManifest(body)
				require.NoError(t, err)

				manifest.Channel = "preview"
				other, err := controlplane.MarshalManifest(manifest)
				require.NoError(t, err)

				fake.Seed(historyKey(1), other)
			},
			wantErr: s3publish.ErrHistoryCorrupt, wantErrText: "channel \"preview\"",
		},
		{
			name: "a history copy over the manifest limit", request: s3publish.RollbackRequest{To: 1},
			mutate:  func(c *s3publish.Config) { c.MaxManifestBytes = 4096 },
			prepare: func(fake *s3fake.Fake) { fake.Seed(historyKey(1), make([]byte, 5000)) },
			wantErr: s3publish.ErrHistoryCorrupt, wantErrText: "over the limit of 4096 bytes",
		},
		{
			name: "the history copy cannot be read", request: s3publish.RollbackRequest{To: 1},
			hook: func(_ *s3fake.Fake, call string) error {
				if call == "GET "+historyKey(1) {
					return unavailable
				}

				return nil
			},
			wantErr: unavailable,
		},
		{
			name: "an object no longer exists: it is named", request: s3publish.RollbackRequest{To: 1},
			prepare: func(fake *s3fake.Fake) { fake.Remove(keys.flagsA) },
			wantErr: s3publish.ErrObjectMissing, wantErrText: nameFlags + " (" + keys.flagsA + ")",
			wantCalls: func(string) []string {
				return []string{"GET " + manifestKey, "GET " + historyKey(1), headBoth[0]}
			},
		},
		{
			name: "an object with another size", request: s3publish.RollbackRequest{To: 1},
			prepare: func(fake *s3fake.Fake) { fake.Seed(keys.flagsA, []byte("short")) },
			wantErr: s3publish.ErrObjectMismatch, wantErrText: keys.flagsA,
		},
		{
			name: "an object with the same size and another checksum", request: s3publish.RollbackRequest{To: 1},
			prepare: func(fake *s3fake.Fake) { fake.Seed(keys.flagsA, corrupted) },
			wantErr: s3publish.ErrObjectMismatch, wantErrText: keys.flagsA,
		},
		{
			name: "an object cannot be checked", request: s3publish.RollbackRequest{To: 1},
			hook: func(_ *s3fake.Fake, call string) error {
				if call == "HEAD "+keys.setsKey {
					return unavailable
				}

				return nil
			},
			wantErr: unavailable, wantErrText: keys.setsKey,
		},
		{
			name:           "objects of another connection are listed and not checked",
			request:        s3publish.RollbackRequest{To: 1},
			mutate:         func(c *s3publish.Config) { c.Connection = "other-connection" },
			wantGeneration: 3,
			wantChanged:    true,
			wantWritten:    true,
			wantSkipped:    []string{nameFlags, nameSets},
			wantCalls: func(etag string) []string {
				return []string{
					"GET " + manifestKey, "GET " + historyKey(1), "GET " + historyKey(2),
					"PUT " + manifestKey + " if-match=" + etag, "PUT " + historyKey(3) + " create",
				}
			},
		},
		{
			name: "another publisher wins the race: abort with a conflict", request: s3publish.RollbackRequest{To: 1},
			hook: func(fake *s3fake.Fake, call string) error {
				if strings.HasPrefix(call, "PUT "+manifestKey) {
					fake.Seed(manifestKey, []byte("someone else"))
				}

				return nil
			},
			wantLiveReplaced: true,
			wantErr:          s3publish.ErrConflict,
		},
		{
			name: "the store reports a conditional-write conflict", request: s3publish.RollbackRequest{To: 1},
			hook: func(_ *s3fake.Fake, call string) error {
				if strings.HasPrefix(call, "PUT "+manifestKey) {
					return &s3fake.StatusError{Status: 409, Code: "ConditionalRequestConflict"}
				}

				return nil
			},
			wantErr: s3publish.ErrConflict,
		},
		{
			name:    "the history write fails after the manifest: live and complete, the error says so",
			request: s3publish.RollbackRequest{To: 1}, wantGeneration: 3, wantChanged: true, wantWritten: true,
			wantObjects: 2, wantErr: s3publish.ErrHistory,
			hook: func(_ *s3fake.Fake, call string) error {
				if call == "PUT "+historyKey(3)+" create" {
					return unavailable
				}

				return nil
			},
		},
		{
			name:    "the history copy of the generation being replaced has other bytes: nothing is written",
			request: s3publish.RollbackRequest{To: 1}, wantErr: s3publish.ErrHistoryConflict,
			prepare: func(fake *s3fake.Fake) { fake.Seed(historyKey(2), []byte("other")) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.run(t)
		})
	}
}

// run publishes the generations, applies the damage of the row, rolls back and checks the outcome.
func (tt *rollbackCase) run(t *testing.T) {
	t.Helper()

	fake := newFake()
	pub := newPublisher(t, fake, nil)

	labels := tt.publishes
	if labels == nil {
		labels = []string{"a", "b"}
	}

	for _, label := range labels {
		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, label)})
		require.NoError(t, err)
	}

	if tt.prepare != nil {
		tt.prepare(fake)
	}

	etag := fake.ETag(manifestKey)
	before, _ := fake.Body(manifestKey)

	fake.ResetCalls()

	fake.Before = func(call string) error {
		if tt.hook != nil {
			return tt.hook(fake, call)
		}

		return nil
	}

	target := pub
	if tt.mutate != nil {
		target = newPublisher(t, fake, tt.mutate)
	}

	res, err := target.Rollback(t.Context(), tt.request)

	if tt.wantErr != nil {
		require.ErrorIs(t, err, tt.wantErr)
	} else {
		require.NoError(t, err)
	}

	if tt.wantErrText != "" {
		require.ErrorContains(t, err, tt.wantErrText)
	}

	if tt.wantCalls != nil {
		assert.Equal(t, tt.wantCalls(etag), fake.Calls())
	}

	assert.Zero(t, countPrefix(fake.Calls(), "PUT objects/"), "objects are immutable: nothing is uploaded")

	live, _ := fake.Body(manifestKey)
	if !tt.wantWritten && !tt.wantLiveReplaced {
		assert.Equal(t, before, live, "the live manifest is untouched")
	}

	if res != nil {
		tt.checkResult(t, fake, res, live)
	}

	fake.AssertConsistent(t)
}

// checkResult checks the result of a rollback that returned one, and the manifest it left.
func (tt *rollbackCase) checkResult(t *testing.T, fake *s3fake.Fake, res *s3publish.Result, live []byte) {
	t.Helper()

	assert.Equal(t, tt.wantGeneration, res.Generation)
	assert.Equal(t, tt.wantChanged, res.Changed)
	assert.Equal(t, tt.wantWritten, res.Written)
	assert.Equal(t, tt.request.To, res.RolledBackTo)
	assert.Len(t, res.Objects, tt.wantObjects)
	assert.Equal(t, tt.wantSkipped, res.Skipped)

	if tt.wantWritten && tt.wantSkipped == nil {
		manifest, _, uerr := controlplane.UnmarshalManifest(live)
		require.NoError(t, uerr)
		assert.Equal(t, res.Generation, manifest.Generation)

		old, _ := fake.Body(historyKey(1))
		want, _, uerr := controlplane.UnmarshalManifest(old)
		require.NoError(t, uerr)
		assert.Equal(t, want.Objects, manifest.Objects, "the objects equal the ones of the target generation")
	}
}
