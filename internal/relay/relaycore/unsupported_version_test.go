package relaycore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const (
	futureSegments = "apiVersion: semaphore/v9\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n"
	goodSegments   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n"
	futureFlagSet  = "apiVersion: semaphore/v9\nkind: FlagSet\nname: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"
	setFileTwo     = "name: two\napiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n"
	setWithSegment = "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\nsegments:\n  - {key: segments/s.yaml}\n"
)

// A document that names a version this relay does not read is refused whole by the flag data, and the other documents
// of the pass go on.
func TestCore_UnsupportedVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files map[string]string
		// wantRoutes is the route of each API key after the first pull.
		wantRoutes map[string]flagruntime.Route
		name       string
		// wantInvalid are the files the flag data reports, by key, with what it kept.
		wantInvalid map[string]bool
		wantFlagSet int
		// wantReason is in the reason of each problem: a flag set file has no apiVersion, so its header is an unknown field.
		wantReason string
	}{
		{
			name:        "the only flag set file has an unsupported version",
			files:       map[string]string{"flagsets/one.yaml": futureFlagSet},
			wantRoutes:  map[string]flagruntime.Route{"key-one": flagruntime.RouteUnknown},
			wantInvalid: map[string]bool{"control/flagsets/one.yaml": false},
			wantReason:  "not a flag set file",
		},
		{
			name: "every flag set file has an unsupported version",
			files: map[string]string{
				"flagsets/one.yaml": futureFlagSet,
				"flagsets/two.yaml": "apiVersion: semaphore/v9\n" + setFileTwo,
			},
			wantRoutes: map[string]flagruntime.Route{
				"key-one": flagruntime.RouteUnknown, "key-two": flagruntime.RouteUnknown,
			},
			wantInvalid: map[string]bool{"control/flagsets/one.yaml": false, "control/flagsets/two.yaml": false},
			wantReason:  "not a flag set file",
		},
		{
			name:        "one of two flag set files has an unsupported version",
			files:       map[string]string{"flagsets/one.yaml": futureFlagSet, "flagsets/two.yaml": setFileTwo},
			wantRoutes:  map[string]flagruntime.Route{"key-one": flagruntime.RouteUnknown, "key-two": flagruntime.RouteFlagSet},
			wantInvalid: map[string]bool{"control/flagsets/one.yaml": false},
			wantReason:  "not a flag set file",
			wantFlagSet: 1,
		},
		{
			name:        "a segments file with an unsupported version refuses the flag set that names it",
			files:       map[string]string{"flagsets/one.yaml": setWithSegment, "segments/s.yaml": futureSegments},
			wantRoutes:  map[string]flagruntime.Route{"key-one": flagruntime.RouteUnknown},
			wantInvalid: map[string]bool{"control/flagsets/one.yaml": false},
			wantReason:  "the object is not valid",
		},
		{
			name:        "a supported segments file raises nothing",
			files:       map[string]string{"flagsets/one.yaml": setWithSegment, "segments/s.yaml": goodSegments},
			wantRoutes:  map[string]flagruntime.Route{"key-one": flagruntime.RouteFlagSet},
			wantInvalid: map[string]bool{},
			wantFlagSet: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			put := filePut(t, dir)
			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{hookEnv: hookURL})

			put("flags/a.yaml", flagsYAML(1))
			put("flags/b.yaml", flagsYAML(2))

			for key, text := range tt.files {
				put(key, []byte(text))
			}

			harness := startFlags(t, fileDoc(dir, ""), opts, &flagStore{})

			harness.awaitFirstPull(t)

			data := harness.core.Status().FlagSources.Data

			assert.True(t, data.Ready, "a refused document never keeps the relay from being ready")
			assert.Equal(t, tt.wantFlagSet, data.FlagSets)

			gotInvalid := map[string]bool{}
			for _, problem := range data.Invalid {
				gotInvalid[problem.File] = problem.KeptPrevious
			}

			assert.Equal(t, tt.wantInvalid, gotInvalid)

			for _, problem := range data.Invalid {
				assert.Contains(t, problem.Reason, tt.wantReason, problem.File)
			}

			for key, want := range tt.wantRoutes {
				_, route := harness.value(key)
				assert.Equal(t, want, route, key)
			}
		})
	}
}

// A flag set that was served and then published with an unsupported version keeps serving what it had, and says so.
func TestCore_UnsupportedVersion_KeepsLastGood(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)
	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})

	put("flags/a.yaml", flagsYAML(1))
	put("flagsets/one.yaml", []byte(setFileOne))

	harness := startFlags(t, fileDoc(dir, ""), opts, &flagStore{})
	harness.awaitFirstPull(t)

	got, route := harness.value("key-one")
	require.Equal(t, flagruntime.RouteFlagSet, route)
	require.EqualValues(t, 1, got)

	put("flagsets/one.yaml", []byte(futureFlagSet))
	harness.poll(t)

	problems := harness.core.Status().FlagSources.Data.Invalid
	require.Len(t, problems, 1)
	assert.Equal(t, "control/flagsets/one.yaml", problems[0].File)
	assert.True(t, problems[0].KeptPrevious, "the last good version is still served")

	got, route = harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)

	put("flagsets/one.yaml", []byte(setFileOne))
	harness.poll(t)

	assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid, "a supported version clears the problem")
}
