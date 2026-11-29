package s3publish_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/testhelpers/s3fake"
)

const jsonManifestKey = "manifests/stable.json"

func TestPublisher_HistoryKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate     func(*s3publish.Config)
		name       string
		want       string
		generation uint64
	}{
		{name: "yaml manifest", generation: 1, want: "manifests/history/stable/1.yaml"},
		{name: "large generation", generation: 4096, want: "manifests/history/stable/4096.yaml"},
		{
			name: "json manifest key", generation: 2,
			mutate: func(c *s3publish.Config) { c.ManifestKey = jsonManifestKey },
			want:   "manifests/history/stable/2.json",
		},
		{
			name: "prefix", generation: 3, mutate: func(c *s3publish.Config) { c.Prefix = "tenant" },
			want: "tenant/manifests/history/stable/3.yaml",
		},
		{
			name: "other channel", generation: 1, mutate: func(c *s3publish.Config) { c.Channel = "preview" },
			want: "manifests/history/preview/1.yaml",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pub := newPublisher(t, newFake(), tt.mutate)

			assert.Equal(t, tt.want, pub.HistoryKey(tt.generation))
		})
	}
}

// historyKeys are the keys that the history scenarios refer to.
type historyKeys struct {
	flagsA, setsKey, flagsB string
}

func newHistoryKeys(t *testing.T) historyKeys {
	t.Helper()

	a := standardObjects(t, "a")
	b := standardObjects(t, "b")

	return historyKeys{
		flagsA:  objectKey(t, a[0].Body),
		setsKey: objectKey(t, a[1].Body),
		flagsB:  objectKey(t, b[0].Body),
	}
}

func TestPublisher_Publish_History(t *testing.T) {
	t.Parallel()

	keys := newHistoryKeys(t)
	unavailable := s3fake.APIError("ServiceUnavailable")

	tests := []struct {
		fail          map[string]error
		seed          func(f *s3fake.Fake)
		mutate        func(*s3publish.Config)
		wantErr       error
		name          string
		wantKeys      []string
		wantWritten   bool
		wantOperation bool
	}{
		{
			name: "the first publish writes the manifest then its history copy", wantWritten: true,
			wantKeys: []string{historyKey(1), manifestKey, keys.flagsA, keys.setsKey},
		},
		{
			name:          "an object upload fails: no manifest and no history copy",
			fail:          map[string]error{"PUT " + keys.setsKey + " create": unavailable},
			wantOperation: true,
			wantKeys:      []string{keys.flagsA},
		},
		{
			name:          "the manifest write fails: no history copy of a generation that never went live",
			fail:          map[string]error{"PUT " + manifestKey + " create": unavailable},
			wantOperation: true,
			wantKeys:      []string{keys.flagsA, keys.setsKey},
		},
		{
			name: "the history write fails: the manifest is live and the error says so", wantWritten: true,
			fail:          map[string]error{"PUT " + historyKey(1) + " create": unavailable},
			wantErr:       s3publish.ErrHistory,
			wantOperation: true,
			wantKeys:      []string{manifestKey, keys.flagsA, keys.setsKey},
		},
		{
			name: "a history copy with other bytes is a conflict and is not overwritten", wantWritten: true,
			seed:     func(f *s3fake.Fake) { f.Seed(historyKey(1), []byte("other")) },
			wantErr:  s3publish.ErrHistoryConflict,
			wantKeys: []string{historyKey(1), manifestKey, keys.flagsA, keys.setsKey},
		},
		{
			name: "a refused create-only write of a copy that cannot be read afterwards is an error", wantWritten: true,
			fail: map[string]error{
				"PUT " + historyKey(1) + " create": &s3fake.StatusError{
					Status: 409,
					Code:   "ConditionalRequestConflict",
				},
			},
			wantErr:  s3publish.ErrHistory,
			wantKeys: []string{manifestKey, keys.flagsA, keys.setsKey},
		},
		{
			name: "a json manifest has a json history copy", wantWritten: true,
			mutate: func(c *s3publish.Config) { c.ManifestKey = jsonManifestKey },
			wantKeys: []string{
				"manifests/history/stable/1.json", jsonManifestKey, keys.flagsA, keys.setsKey,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			manifest := manifestKey
			if tt.mutate != nil {
				manifest = jsonManifestKey
			}

			fake := newFakeFor(manifest)
			if tt.seed != nil {
				tt.seed(fake)
			}

			fake.Before = func(call string) error { return tt.fail[call] }

			res, err := newPublisher(t, fake, tt.mutate).Publish(
				t.Context(), s3publish.Request{Objects: standardObjects(t, "a")},
			)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}

			if tt.wantErr == nil && !tt.wantOperation {
				require.NoError(t, err)
			}

			_, isOperation := errors.AsType[*s3publish.OperationError](err)

			assert.Equal(t, tt.wantOperation, isOperation)
			assert.Equal(t, tt.wantWritten, res != nil && res.Written)
			assert.Equal(t, slices.Sorted(slices.Values(tt.wantKeys)), fake.Keys())
			fake.AssertConsistent(t)

			if res != nil && tt.wantErr == nil {
				live, _ := fake.Body(manifest)
				copied, _ := fake.Body(res.HistoryKey)

				assert.Equal(t, live, copied, "the history copy holds the exact bytes of the live manifest")
			}
		})
	}
}

func TestPublisher_Publish_HistoryRepair(t *testing.T) {
	t.Parallel()

	keys := newHistoryKeys(t)
	unavailable := s3fake.APIError("ServiceUnavailable")
	lostHistory := map[string]error{"PUT " + historyKey(1) + " create": unavailable}

	tests := []struct {
		firstFail   map[string]error
		secondFail  map[string]error
		seed        func(f *s3fake.Fake)
		wantErr     error
		name        string
		secondLabel string
		wantCalls   []string
		secondDry   bool
		// race makes another writer create the identical copy of generation 1 just before our create-only write.
		race        bool
		wantWritten bool
		// wantCopy says whether the history copy of generation 1 is the live manifest of generation 1 afterwards.
		wantCopy1 bool
	}{
		{
			name: "no change: a missing copy of the live manifest is written", firstFail: lostHistory, secondLabel: "a",
			wantCalls: []string{
				"GET " + manifestKey, "HEAD " + keys.flagsA, "HEAD " + keys.setsKey, "GET " + historyKey(1),
				"PUT " + historyKey(1) + " create",
			},
			wantCopy1: true,
		},
		{
			name: "no change with an existing copy: one read, no write", secondLabel: "a",
			wantCalls: []string{
				"GET " + manifestKey, "HEAD " + keys.flagsA, "HEAD " + keys.setsKey, "GET " + historyKey(1),
			},
			wantCopy1: true,
		},
		{
			name: "no change, dry run: nothing is written", firstFail: lostHistory, secondLabel: "a", secondDry: true,
			wantCalls: []string{"GET " + manifestKey, "HEAD " + keys.flagsA, "HEAD " + keys.setsKey},
		},
		{
			name:      "a missing copy of the manifest being replaced is written before the replacement",
			firstFail: lostHistory, secondLabel: "b", wantWritten: true, wantCopy1: true,
			wantCalls: []string{
				"GET " + manifestKey, "HEAD " + keys.flagsB, "PUT " + keys.flagsB + " create", "HEAD " + keys.setsKey,
				"GET " + historyKey(1), "PUT " + historyKey(1) + " create",
				"PUT " + manifestKey + " if-match=", "PUT " + historyKey(2) + " create",
			},
		},
		{
			name: "a copy of the manifest being replaced with other bytes stops the replacement",
			seed: func(f *s3fake.Fake) { f.Seed(historyKey(1), []byte("other")) }, secondLabel: "b",
			wantErr: s3publish.ErrHistoryConflict,
			wantCalls: []string{
				"GET " + manifestKey, "HEAD " + keys.flagsB, "PUT " + keys.flagsB + " create", "HEAD " + keys.setsKey,
				"GET " + historyKey(1),
			},
		},
		{
			name:       "a copy that cannot be read stops the replacement",
			secondFail: map[string]error{"GET " + historyKey(1): unavailable}, secondLabel: "b",
			wantErr: s3publish.ErrHistory, wantCopy1: true,
			wantCalls: []string{
				"GET " + manifestKey, "HEAD " + keys.flagsB, "PUT " + keys.flagsB + " create", "HEAD " + keys.setsKey,
				"GET " + historyKey(1),
			},
		},
		{
			name:        "another writer creates the identical copy first: the refused create-only write is accepted",
			secondLabel: "b", firstFail: lostHistory, race: true, wantWritten: true, wantCopy1: true,
			wantCalls: []string{
				"GET " + manifestKey, "HEAD " + keys.flagsB, "PUT " + keys.flagsB + " create", "HEAD " + keys.setsKey,
				"GET " + historyKey(1), "PUT " + historyKey(1) + " create", "GET " + historyKey(1),
				"PUT " + manifestKey + " if-match=", "PUT " + historyKey(2) + " create",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			pub := newPublisher(t, fake, nil)

			// The first publication, with its own failure.
			fake.Before = func(call string) error { return tt.firstFail[call] }

			if tt.seed != nil {
				tt.seed(fake)
			}

			_, _ = pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})

			liveFirst, _ := fake.Body(manifestKey)
			etag := fake.ETag(manifestKey)

			fake.ResetCalls()

			fake.Before = func(call string) error {
				if tt.race && call == "PUT "+historyKey(1)+" create" {
					fake.Seed(historyKey(1), liveFirst)
				}

				return tt.secondFail[call]
			}

			res, err := pub.Publish(
				t.Context(), s3publish.Request{Objects: standardObjects(t, tt.secondLabel), DryRun: tt.secondDry},
			)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantWritten, res.Written)
			}

			wantCalls := make([]string, len(tt.wantCalls))
			for i, call := range tt.wantCalls {
				wantCalls[i] = call
				if call == "PUT "+manifestKey+" if-match=" {
					wantCalls[i] += etag
				}
			}

			assert.Equal(t, wantCalls, fake.Calls())

			copy1, found := fake.Body(historyKey(1))
			assert.Equal(t, tt.wantCopy1, found && bytes.Equal(copy1, liveFirst))
		})
	}
}
