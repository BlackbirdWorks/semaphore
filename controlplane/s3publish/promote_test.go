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

const (
	canaryChannel = "canary"
	canaryKey     = "manifests/canary.yaml"
	customKey     = "channels/canary.json"
	pathChannel   = "a/b"
	conflictCode  = "ConditionalRequestConflict"
)

// promoteCase is one row of TestPublisher_Promote.
type promoteCase struct {
	wantErr         error
	prepare         func(f *s3fake.Fake)
	hook            func(f *s3fake.Fake, call string) error
	mutate          func(*s3publish.Config)
	wantCalls       func(etag string) []string
	wantErrText     string
	name            string
	wantSkipped     []string
	canary          []string
	stable          []string
	request         s3publish.PromoteRequest
	wantGeneration  uint64
	wantPrevious    uint64
	wantSource      uint64
	wantObjects     int
	wantChanged     bool
	wantWritten     bool
	wantLiveChanged bool
}

func TestPublisher_Promote(t *testing.T) {
	t.Parallel()

	keys := newHistoryKeys(t)
	flagsC := objectKey(t, flagsBody(t, "c"))
	headBoth := []string{"HEAD " + flagsC, "HEAD " + keys.setsKey}
	from := s3publish.PromoteRequest{From: canaryChannel}

	tests := []promoteCase{
		{
			name: "the target gets a new generation above its own, whatever the source generation is", request: from,
			wantGeneration: 4, wantPrevious: 3, wantSource: 1, wantChanged: true, wantWritten: true, wantObjects: 2,
			wantCalls: func(etag string) []string {
				return append(append([]string{"GET " + canaryKey, "GET " + manifestKey}, headBoth...),
					"GET "+historyKey(3), "PUT "+manifestKey+" if-match="+etag, "PUT "+historyKey(4)+" create")
			},
		},
		{
			name: "a source generation above the target does not raise the target to it", request: from,
			stable: []string{"a"}, canary: []string{"x", "y", "c"},
			wantGeneration: 2, wantPrevious: 1, wantSource: 3, wantChanged: true, wantWritten: true, wantObjects: 2,
		},
		{
			name: "an explicit generation", request: s3publish.PromoteRequest{From: canaryChannel, Generation: 10},
			wantGeneration: 10, wantPrevious: 3, wantSource: 1, wantChanged: true, wantWritten: true, wantObjects: 2,
		},
		{
			name:           "dry run reads and checks and writes nothing",
			request:        s3publish.PromoteRequest{From: canaryChannel, DryRun: true},
			wantGeneration: 4,
			wantPrevious:   3,
			wantSource:     1,
			wantChanged:    true,
			wantObjects:    2,
			wantCalls: func(string) []string {
				return append([]string{"GET " + canaryKey, "GET " + manifestKey}, headBoth...)
			},
		},
		{
			name: "the target already lists these objects: no change", request: from, stable: []string{"a", "b", "c"},
			wantGeneration: 3, wantPrevious: 3, wantSource: 1, wantObjects: 2,
			wantCalls: func(string) []string {
				return append(
					append([]string{"GET " + canaryKey, "GET " + manifestKey}, headBoth...),
					"GET "+historyKey(3),
				)
			},
		},
		{
			name:    "the source has a manifest of its own key",
			request: s3publish.PromoteRequest{From: canaryChannel, FromManifestKey: customKey},
			prepare: func(fake *s3fake.Fake) {
				fake.Seed(customKey, mustSeedCanary(t, fake, canaryKey))
				fake.Remove(canaryKey)
			},
			wantGeneration: 4,
			wantPrevious:   3,
			wantSource:     1,
			wantChanged:    true,
			wantWritten:    true,
			wantObjects:    2,
		},
		{
			name:    "the target channel has no manifest and the request creates it",
			request: s3publish.PromoteRequest{From: canaryChannel, CreateTarget: true}, stable: []string{},
			wantGeneration: 1, wantSource: 1, wantChanged: true, wantWritten: true, wantObjects: 2,
			wantCalls: func(string) []string {
				return append(append([]string{"GET " + canaryKey, "GET " + manifestKey}, headBoth...),
					"PUT "+manifestKey+" create", "PUT "+historyKey(1)+" create")
			},
		},
		{
			name: "objects of another connection are listed and not checked", request: from,
			mutate:         func(c *s3publish.Config) { c.Connection = "other-connection" },
			wantGeneration: 4, wantPrevious: 3, wantSource: 1, wantChanged: true, wantWritten: true,
			wantSkipped: []string{nameFlags, nameSets},
			wantCalls: func(etag string) []string {
				return []string{
					"GET " + canaryKey, "GET " + manifestKey, "GET " + historyKey(3),
					"PUT " + manifestKey + " if-match=" + etag, "PUT " + historyKey(4) + " create",
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.run(t)
		})
	}
}

func TestPublisher_Promote_Errors(t *testing.T) {
	t.Parallel()

	keys := newHistoryKeys(t)
	flagsC := objectKey(t, flagsBody(t, "c"))
	unavailable := s3fake.APIError("ServiceUnavailable")
	headBoth := []string{"HEAD " + flagsC, "HEAD " + keys.setsKey}
	from := s3publish.PromoteRequest{From: canaryChannel}

	// corrupted is the canary flag object with one byte changed: same size, other checksum.
	original := flagsBody(t, "c")
	corrupted := append([]byte{}, original...)
	corrupted[len(corrupted)-2] ^= 0x01

	tests := []promoteCase{
		{
			name:    "an explicit generation that does not increase",
			request: s3publish.PromoteRequest{From: canaryChannel, Generation: 3}, wantErr: s3publish.ErrGeneration,
			wantErrText: "requested 3, the bucket holds 3",
		},
		{
			name: "the source channel has no manifest", request: from, canary: []string{},
			wantErr: s3publish.ErrNoSource, wantErrText: `channel "canary" at ` + canaryKey,
			wantCalls: func(string) []string { return []string{"GET " + canaryKey} },
		},
		{
			name: "the target channel has no manifest", request: from, stable: []string{},
			wantErr: s3publish.ErrNoTarget, wantErrText: `channel "stable" at ` + manifestKey,
			wantCalls: func(string) []string { return []string{"GET " + canaryKey, "GET " + manifestKey} },
		},
		{
			name: "the key of the source holds another channel", request: from, wantErr: s3publish.ErrChannelMismatch,
			prepare: func(fake *s3fake.Fake) {
				body, _ := fake.Body(manifestKey)
				fake.Seed(canaryKey, body)
			},
			wantErrText: canaryKey + ` holds channel "stable", want "canary"`,
			wantCalls:   func(string) []string { return []string{"GET " + canaryKey} },
		},
		{
			name: "the key of the target holds another channel", request: from, wantErr: s3publish.ErrChannelMismatch,
			prepare: func(fake *s3fake.Fake) {
				body, _ := fake.Body(canaryKey)
				fake.Seed(manifestKey, body)
			},
			wantErrText: manifestKey + ` holds channel "canary", want "stable"`,
			wantCalls:   func(string) []string { return []string{"GET " + canaryKey, "GET " + manifestKey} },
		},
		{
			name: "the source and the target are one channel", request: s3publish.PromoteRequest{From: testChannel},
			wantErr: s3publish.ErrInvalid, wantCalls: func(string) []string { return nil },
		},
		{
			name: "the source channel name is a path",
			request: s3publish.PromoteRequest{
				From: pathChannel,
			},
			wantErr:     s3publish.ErrConfig,
			wantErrText: `"` + pathChannel + `"`,
			wantCalls:   func(string) []string { return nil },
		},
		{
			name:    "the source channel name is a dot segment",
			request: s3publish.PromoteRequest{From: ".."}, wantErr: s3publish.ErrConfig,
			wantCalls: func(string) []string { return nil },
		},
		{
			name:    "the source channel name is empty",
			request: s3publish.PromoteRequest{}, wantErr: s3publish.ErrConfig,
			wantCalls: func(string) []string { return nil },
		},
		{
			name:    "both channels share one manifest key",
			request: s3publish.PromoteRequest{From: canaryChannel, FromManifestKey: manifestKey},
			wantErr: s3publish.ErrInvalid, wantErrText: "share the manifest key " + manifestKey,
			wantCalls: func(string) []string { return nil },
		},
		{
			name: "the source manifest does not decode", request: from, wantErr: s3publish.ErrPreviousManifest,
			prepare: func(fake *s3fake.Fake) { fake.Seed(canaryKey, []byte("not: a manifest")) },
		},
		{
			name: "the source manifest cannot be read", request: from, wantErr: unavailable,
			hook: func(_ *s3fake.Fake, call string) error {
				if call == "GET "+canaryKey {
					return unavailable
				}

				return nil
			},
		},
		{
			name: "an object no longer exists: it is named", request: from,
			prepare: func(fake *s3fake.Fake) { fake.Remove(flagsC) },
			wantErr: s3publish.ErrObjectMissing, wantErrText: nameFlags + " (" + flagsC + ")",
			wantCalls: func(string) []string { return []string{"GET " + canaryKey, "GET " + manifestKey, headBoth[0]} },
		},
		{
			name: "an object with another size", request: from,
			prepare: func(fake *s3fake.Fake) { fake.Seed(flagsC, []byte("short")) },
			wantErr: s3publish.ErrObjectMismatch, wantErrText: flagsC + " has 5 bytes",
		},
		{
			name: "an object with the same size and another checksum", request: from,
			prepare: func(fake *s3fake.Fake) { fake.Seed(flagsC, corrupted) },
			wantErr: s3publish.ErrObjectMismatch, wantErrText: flagsC + " has another sha256",
		},
		{
			name: "an object cannot be checked", request: from, wantErr: unavailable, wantErrText: keys.setsKey,
			hook: func(_ *s3fake.Fake, call string) error {
				if call == "HEAD "+keys.setsKey {
					return unavailable
				}

				return nil
			},
		},
		{
			name: "another publisher wins the race: abort with a conflict", request: from,
			hook: func(fake *s3fake.Fake, call string) error {
				if strings.HasPrefix(call, "PUT "+manifestKey) {
					fake.Seed(manifestKey, []byte("someone else"))
				}

				return nil
			},
			wantLiveChanged: true, wantErr: s3publish.ErrConflict,
		},
		{
			name: "the store reports a conditional-write conflict", request: from, wantErr: s3publish.ErrConflict,
			hook: func(_ *s3fake.Fake, call string) error {
				if strings.HasPrefix(call, "PUT "+manifestKey) {
					return &s3fake.StatusError{Status: 409, Code: conflictCode}
				}

				return nil
			},
		},
		{
			name: "the history write fails after the manifest: live and complete, the error says so", request: from,
			wantGeneration: 4, wantPrevious: 3, wantSource: 1, wantChanged: true, wantWritten: true, wantObjects: 2,
			wantErr: s3publish.ErrHistory,
			hook: func(_ *s3fake.Fake, call string) error {
				if call == "PUT "+historyKey(4)+" create" {
					return unavailable
				}

				return nil
			},
		},
		{
			name:    "the history copy of the generation being replaced has other bytes: nothing is written",
			request: from,
			prepare: func(fake *s3fake.Fake) { fake.Seed(historyKey(3), []byte("other")) },
			wantErr: s3publish.ErrHistoryConflict,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.run(t)
		})
	}
}

// mustSeedCanary returns the bytes of the manifest at key.
func mustSeedCanary(t *testing.T, fake *s3fake.Fake, key string) []byte {
	t.Helper()

	body, found := fake.Body(key)
	require.True(t, found)

	return body
}

// run publishes the channels, applies the damage of the row, promotes and checks the outcome.
func (tt *promoteCase) run(t *testing.T) {
	t.Helper()

	fake := newFake()
	pub := newPublisher(t, fake, nil)
	source := newPublisher(t, fake, func(c *s3publish.Config) { c.Channel = canaryChannel })

	publishLabels(t, pub, tt.stable, []string{"a", "b", "a"})
	publishLabels(t, source, tt.canary, []string{"c"})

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

	res, err := target.Promote(t.Context(), tt.request)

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
	assert.Zero(t, countPrefix(fake.Calls(), "PUT "+canaryKey), "the source channel is never written")

	live, found := fake.Body(manifestKey)
	if !tt.wantWritten && !tt.wantLiveChanged && found {
		assert.Equal(t, before, live, "the live manifest is untouched")
	}

	if res != nil {
		tt.checkResult(t, fake, res, live)
	}

	fake.AssertConsistent(t)
}

// publishLabels publishes one generation per label; nil labels mean the default ones.
func publishLabels(t *testing.T, pub *s3publish.Publisher, labels, def []string) {
	t.Helper()

	if labels == nil {
		labels = def
	}

	for _, label := range labels {
		_, err := pub.Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, label)})
		require.NoError(t, err)
	}
}

// checkResult checks the result of a promotion that returned one, and the manifest it left.
func (tt *promoteCase) checkResult(t *testing.T, fake *s3fake.Fake, res *s3publish.Result, live []byte) {
	t.Helper()

	assert.Equal(t, tt.wantGeneration, res.Generation)
	assert.Equal(t, tt.wantPrevious, res.Previous)
	assert.Equal(t, tt.wantSource, res.SourceGeneration)
	assert.Equal(t, tt.wantChanged, res.Changed)
	assert.Equal(t, tt.wantWritten, res.Written)
	assert.Equal(t, tt.request.From, res.PromotedFrom)
	assert.Equal(t, testChannel, res.Channel)
	assert.Len(t, res.Objects, tt.wantObjects)
	assert.Equal(t, tt.wantSkipped, res.Skipped)

	if tt.wantWritten {
		manifest, _, err := controlplane.UnmarshalManifest(live)
		require.NoError(t, err)
		assert.Equal(t, res.Generation, manifest.Generation)
		assert.Equal(t, testChannel, manifest.Channel)

		srcKey := canaryKey
		if tt.request.FromManifestKey != "" {
			srcKey = tt.request.FromManifestKey
		}

		srcBody, _ := fake.Body(srcKey)
		src, _, err := controlplane.UnmarshalManifest(srcBody)
		require.NoError(t, err)
		assert.Equal(t, src.Objects, manifest.Objects, "the objects equal the ones of the source channel")
	}
}

func TestCheckChannel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		channel string
	}{
		{name: "a plain name", channel: canaryChannel},
		{name: "a name with a dot inside", channel: "eu.west"},
		{name: "empty", channel: "", wantErr: s3publish.ErrConfig},
		{name: "a slash", channel: pathChannel, wantErr: s3publish.ErrConfig},
		{name: "a backslash", channel: `a\b`, wantErr: s3publish.ErrConfig},
		{name: "a dot segment", channel: ".", wantErr: s3publish.ErrConfig},
		{name: "a parent segment", channel: "..", wantErr: s3publish.ErrConfig},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := s3publish.CheckChannel(tt.channel)
			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestManifestKeyFor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prefix  string
		channel string
		want    string
	}{
		{name: "no prefix", channel: canaryChannel, want: "manifests/canary.yaml"},
		{name: "a prefix with a slash", prefix: "tenant/", channel: "stable", want: "tenant/manifests/stable.yaml"},
		{name: "a prefix without a slash", prefix: "tenant", channel: "stable", want: "tenant/manifests/stable.yaml"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, s3publish.ManifestKeyFor(tt.prefix, tt.channel))

			pub := newPublisher(t, newFake(), func(c *s3publish.Config) { c.Prefix, c.Channel = tt.prefix, tt.channel })
			assert.Equal(t, tt.want, pub.ManifestKey(), "New derives the same key")
		})
	}
}

// A manifest that cannot be used (a broken document, another apiVersion) stops promote with ErrPreviousManifest; the
// error does not offer ReplaceInvalidManifest, which promote does not have, while Publish still does.
func TestPublisher_Promote_UnusableManifest(t *testing.T) {
	t.Parallel()

	otherVersion := []byte(
		"apiVersion: semaphore.blackbirdworks.io/v99\nkind: Manifest\nchannel: canary\ngeneration: 1\n",
	)

	tests := []struct {
		name    string
		key     string
		body    []byte
		wantGet []string
	}{
		{
			name: "source is not a document", key: canaryKey, body: []byte("{{{"),
			wantGet: []string{"GET " + canaryKey},
		},
		{
			name: "source has another apiVersion", key: canaryKey, body: otherVersion,
			wantGet: []string{"GET " + canaryKey},
		},
		{
			name: "target is not a document", key: manifestKey, body: []byte("{{{"),
			wantGet: []string{"GET " + canaryKey, "GET " + manifestKey},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			pub := newPublisher(t, fake, nil)
			source := newPublisher(t, fake, func(c *s3publish.Config) { c.Channel = canaryChannel })
			publishLabels(t, pub, nil, []string{"a"})
			publishLabels(t, source, nil, []string{"c"})
			fake.Seed(tt.key, tt.body)
			fake.ResetCalls()

			_, err := pub.Promote(t.Context(), s3publish.PromoteRequest{From: canaryChannel})
			require.ErrorIs(t, err, s3publish.ErrPreviousManifest)
			require.ErrorContains(t, err, tt.key)
			assert.NotContains(t, err.Error(), "ReplaceInvalidManifest")
			assert.NotContains(t, err.Error(), "--replace-invalid-manifest")
			assert.Equal(t, tt.wantGet, fake.Calls(), "nothing is written")
		})
	}

	t.Run("publish still says how to replace", func(t *testing.T) {
		t.Parallel()

		fake := newFake()
		fake.Seed(manifestKey, []byte("{{{"))

		_, err := newPublisher(t, fake, nil).Publish(t.Context(), s3publish.Request{Objects: standardObjects(t, "a")})
		require.ErrorIs(t, err, s3publish.ErrPreviousManifest)
		require.ErrorContains(t, err, "ReplaceInvalidManifest")
		require.ErrorContains(t, err, "--replace-invalid-manifest")
	})
}
