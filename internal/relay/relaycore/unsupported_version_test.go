package relaycore_test

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	pathSetOne = "flagsets/one.yaml"
	pathSetTwo = "flagsets/two.yaml"
	fileSetOne = "control/" + pathSetOne
	fileSetTwo = "control/" + pathSetTwo

	futureSegments = "apiVersion: semaphore/v9\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n"
	goodSegments   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n"
)

// problem is a flag set file that the flag data refuses.
func problem(file, reason string, kept bool) flagdata.Problem {
	return flagdata.Problem{File: file, Reason: reason, Kind: flagdata.ProblemInvalid, KeptPrevious: kept}
}

// A document that names a version this relay does not read is refused whole by the flag data, and the other documents
// of the pass go on. A flag set that was served and then published with an unsupported version keeps serving what it
// had, and says so; a supported version clears the problem.
func TestCore_UnsupportedVersion(t *testing.T) {
	t.Parallel()

	type row struct {
		files map[string]string
		// wantServes is the value that each API key reaches after the first pull (nil: no flag set).
		wantServes  map[string]any
		wantInvalid []flagdata.Problem
		wantFlagSet int
	}

	rows(t, map[string]row{
		"the only flag set file has an unsupported version": {
			files:       map[string]string{pathSetOne: futureFlagSet()},
			wantServes:  map[string]any{apiKeyOne(): nil},
			wantInvalid: []flagdata.Problem{problem(fileSetOne, "not a flag set file: line 1: unknown field", false)},
		},
		"every flag set file has an unsupported version": {
			files: map[string]string{
				pathSetOne: futureFlagSet(),
				pathSetTwo: "apiVersion: semaphore/v9\n" + setFileTwo(),
			},
			wantServes: map[string]any{apiKeyOne(): nil, apiKeyTwo(): nil},
			wantInvalid: []flagdata.Problem{
				problem(fileSetOne, "not a flag set file: line 1: unknown field", false),
				problem(fileSetTwo, "not a flag set file: line 1: unknown field", false),
			},
		},
		"one of two flag set files has an unsupported version": {
			files:       map[string]string{pathSetOne: futureFlagSet(), pathSetTwo: setFileTwo()},
			wantServes:  map[string]any{apiKeyOne(): nil, apiKeyTwo(): 2},
			wantInvalid: []flagdata.Problem{problem(fileSetOne, "not a flag set file: line 1: unknown field", false)},
			wantFlagSet: 1,
		},
		"a segments file with an unsupported version refuses the flag set that names it": {
			files:      map[string]string{pathSetOne: setWithSegment(), "segments/s.yaml": futureSegments},
			wantServes: map[string]any{apiKeyOne(): nil},
			wantInvalid: []flagdata.Problem{
				problem(fileSetOne, "segments control/segments/s.yaml: the object is not valid", false),
			},
		},
		"a supported segments file raises nothing": {
			files:       map[string]string{pathSetOne: setWithSegment(), "segments/s.yaml": goodSegments},
			wantServes:  map[string]any{apiKeyOne(): 1},
			wantFlagSet: 1,
		},
	}, func(t *testing.T, tt row) {
		t.Helper()

		dir := t.TempDir()
		put := filePut(t, dir)

		put("flags/a.yaml", flagsYAML(1))
		put("flags/b.yaml", flagsYAML(2))

		for key, text := range tt.files {
			put(key, []byte(text))
		}

		harness := startFlags(t, fileDocQuiet(dir, ""), secretOptions(nil), &flagStore{bubble: true})
		harness.awaitFirstPull(t)

		data := harness.core.Status().FlagSources.Data

		assert.True(t, data.Ready, "a refused document never keeps the relay from being ready")
		assert.Equal(t, tt.wantFlagSet, data.FlagSets)
		assert.ElementsMatch(t, tt.wantInvalid, data.Invalid)

		for key, want := range tt.wantServes {
			route := flagruntime.RouteFlagSet
			if want == nil {
				route = flagruntime.RouteUnknown
			}

			harness.wantServes(t, key, route, want)
		}
	})
}

// A flag set that was served and then published with an unsupported version keeps serving what it had, and says so.
func TestCore_UnsupportedVersion_KeepsLastGood(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)

		put("flags/a.yaml", flagsYAML(1))
		put(pathSetOne, []byte(setFileOne))

		harness := startFlags(t, fileDocQuiet(dir, ""), secretOptions(nil), &flagStore{bubble: true})
		harness.awaitFirstPull(t)
		harness.wantServes(t, apiKeyOne(), flagruntime.RouteFlagSet, 1)

		put(pathSetOne, []byte(futureFlagSet()))
		harness.poll(t)

		// the last good version is still served
		assert.Equal(
			t,
			[]flagdata.Problem{problem(fileSetOne, "not a flag set file: line 1: unknown field", true)},
			harness.invalid(),
		)
		harness.wantServes(t, apiKeyOne(), flagruntime.RouteFlagSet, 1)

		put(pathSetOne, []byte(setFileOne))
		harness.poll(t)

		assert.Empty(t, harness.invalid(), "a supported version clears the problem")
	})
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
