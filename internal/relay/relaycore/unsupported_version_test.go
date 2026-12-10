package relaycore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	pathSetOne = "flagsets/one.yaml"
	pathSetTwo = "flagsets/two.yaml"
	fileSetOne = "control/" + pathSetOne
	fileSetTwo = "control/" + pathSetTwo

	reasonNotFlagSet    = "not a flag set file"
	reasonObjectInvalid = "the object is not valid"

	futureSegments = "apiVersion: semaphore/v9\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n"
	goodSegments   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n"
)

// A document that names a version this relay does not read is refused whole by the flag data, and the other documents
// of the pass go on.
func TestCore_UnsupportedVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files map[string]string
		// wantRoutes is the route of each API key after the first pull.
		wantRoutes map[string]flagruntime.Route
		// wantInvalid are the files the flag data reports, by key, with what it kept.
		wantInvalid map[string]bool
		name        string
		// wantReason is in the reason of each problem: a flag set file has no apiVersion field, so a header is
		// an unknown field.
		wantReason  string
		wantFlagSet int
	}{
		{
			name:        "the only flag set file has an unsupported version",
			files:       map[string]string{pathSetOne: futureFlagSet()},
			wantRoutes:  map[string]flagruntime.Route{apiKeyOne(): flagruntime.RouteUnknown},
			wantInvalid: map[string]bool{fileSetOne: false},
			wantReason:  reasonNotFlagSet,
		},
		{
			name: "every flag set file has an unsupported version",
			files: map[string]string{
				pathSetOne: futureFlagSet(),
				pathSetTwo: "apiVersion: semaphore/v9\n" + setFileTwo(),
			},
			wantRoutes: map[string]flagruntime.Route{
				apiKeyOne(): flagruntime.RouteUnknown, apiKeyTwo(): flagruntime.RouteUnknown,
			},
			wantInvalid: map[string]bool{fileSetOne: false, fileSetTwo: false},
			wantReason:  reasonNotFlagSet,
		},
		{
			name:  "one of two flag set files has an unsupported version",
			files: map[string]string{pathSetOne: futureFlagSet(), pathSetTwo: setFileTwo()},
			wantRoutes: map[string]flagruntime.Route{
				apiKeyOne(): flagruntime.RouteUnknown, apiKeyTwo(): flagruntime.RouteFlagSet,
			},
			wantInvalid: map[string]bool{fileSetOne: false},
			wantReason:  reasonNotFlagSet,
			wantFlagSet: 1,
		},
		{
			name:        "a segments file with an unsupported version refuses the flag set that names it",
			files:       map[string]string{pathSetOne: setWithSegment(), "segments/s.yaml": futureSegments},
			wantRoutes:  map[string]flagruntime.Route{apiKeyOne(): flagruntime.RouteUnknown},
			wantInvalid: map[string]bool{fileSetOne: false},
			wantReason:  reasonObjectInvalid,
		},
		{
			name:        "a supported segments file raises nothing",
			files:       map[string]string{pathSetOne: setWithSegment(), "segments/s.yaml": goodSegments},
			wantRoutes:  map[string]flagruntime.Route{apiKeyOne(): flagruntime.RouteFlagSet},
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
	put(pathSetOne, []byte(setFileOne))

	harness := startFlags(t, fileDoc(dir, ""), opts, &flagStore{})
	harness.awaitFirstPull(t)

	got, route := harness.value(apiKeyOne())
	require.Equal(t, flagruntime.RouteFlagSet, route)
	require.EqualValues(t, 1, got)

	put(pathSetOne, []byte(futureFlagSet()))
	harness.poll(t)

	problems := harness.core.Status().FlagSources.Data.Invalid
	require.Len(t, problems, 1)
	assert.Equal(t, fileSetOne, problems[0].File)
	assert.True(t, problems[0].KeptPrevious, "the last good version is still served")

	got, route = harness.value(apiKeyOne())
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)

	put(pathSetOne, []byte(setFileOne))
	harness.poll(t)

	assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid, "a supported version clears the problem")
}

// apiKeyOne returns the fake value that the tests use.
func apiKeyOne() string {
	return testsecret.Decode("a2V5LW9uZQ==")
}

// apiKeyTwo returns the fake value that the tests use.
func apiKeyTwo() string {
	return testsecret.Decode("a2V5LXR3bw==")
}

// futureFlagSet is a document of the tests: it holds the key of its flag set.
func futureFlagSet() string {
	return "apiVersion: semaphore/v9\nkind: FlagSet\n" + setHeaderOne()
}

// setFileTwo is a document of the tests: it holds the key of its flag set.
func setFileTwo() string {
	return "name: two\napiKeys: [" + testsecret.Decode("a2V5LXR3bw==") + "]\nflags:\n  - {key: flags/b.yaml}\n"
}

// setWithSegment is a document of the tests: it holds the key of its flag set.
func setWithSegment() string {
	return setHeaderOne() + "segments:\n  - {key: segments/s.yaml}\n"
}

// setHeaderOne is a document of the tests: it holds the key of its flag set.
func setHeaderOne() string {
	return "name: one\napiKeys: [" + testsecret.Decode("a2V5LW9uZQ==") + "]\nflags:\n  - {key: flags/a.yaml}\n"
}
