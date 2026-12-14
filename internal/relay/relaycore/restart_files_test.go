package relaycore_test

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const (
	queryFlag = "f:\n  variations: {on: %d, off: 0}\n  targeting:\n" +
		"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"
	brokenSegments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: [\n"
	segmentsFile   = "s.yaml"
	segmentsKey    = "segments/s.yaml"
	keyOne         = "key-one"
	// notServed is how fmt prints the value of a flag that is not served.
	notServed   = "<nil>"
	caseMissing = "missing"
	caseInvalid = "invalid"

	sectionFile    = "the flags section of the bootstrap file"
	segmentsGone   = "segments src/s.yaml: the object does not exist"
	segmentsBroken = "the object is not a valid document: decode error at line 3"
)

// restartSection starts a core on a directory with a cache directory; a second call is the restart.
func restartSection(t *testing.T, dir, cacheDir string, flagKeys, segmentKeys []string) *sectionRig {
	t.Helper()

	doc := sectionDoc(dir, cacheDir, flagKeys, segmentKeys)

	return &sectionRig{
		rig: startFlags(t, doc, secretOptions(nil), &flagStore{bubble: true}), dir: dir, put: filePut(t, dir),
	}
}

// wantWell asserts that the status lists no problem of a file.
func wantWell(t *testing.T, harness *rig) {
	t.Helper()

	assert.Empty(t, harness.invalid())
}

// invalid is the problems of the files that the status lists once the round is over.
func (r *rig) invalid() []flagdata.Problem {
	synctest.Wait()

	return r.core.Status().FlagSources.Data.Invalid
}

// A restart while one file of the flags section is gone: the flags that file served before are still served, and the
// cache keeps them for the next restart; the file loads again when it comes back.
func TestCore_Restart_FlagsSectionKeepsFailingFile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		cacheDir := filepath.Join(t.TempDir(), "cache")
		keys := []string{sectA, sectB}

		put := filePut(t, dir)
		put(sectA, namedFlagDoc("fa", 1))
		put(sectB, namedFlagDoc("fb", 2))

		first := restartSection(t, dir, cacheDir, keys, nil)
		first.wantValue(t, "fb", 2)
		stop(t, first.rig)

		first.remove(t, sectB)

		wantProblem := []flagdata.Problem{{
			File:         sectionFile + " / flags src/b.yaml",
			Reason:       "flags src/b.yaml: the object does not exist",
			Kind:         flagdata.ProblemMissing,
			KeptPrevious: true,
		}}

		// two restarts in a row: the second reads what the first wrote
		for range 2 {
			run := restartSection(t, dir, cacheDir, keys, nil)
			run.poll(t)
			assert.Equal(t, map[string]string{"fa": "1", "fb": "2"}, run.answers("", "fa", "fb"))
			assert.Equal(t, wantProblem, run.invalid())
			stop(t, run.rig)
		}

		run := restartSection(t, dir, cacheDir, keys, nil)
		run.put(sectB, namedFlagDoc("fb", 7))

		for range missingSkip + 1 {
			if got, _ := run.flag("", "fb"); fmt.Sprint(got) == "7" {
				break
			}

			run.poll(t)
		}

		run.wantServed(t, map[string]string{"fa": "1", "fb": "7"})
	})
}

// restartBothFiles runs a core on a flag set file that names two flag files until it serves both and stops it; then it
// writes the flag set file after (when it is not empty) and removes the second flag file. The restarts of the test read
// the returned bootstrap file.
func restartBothFiles(t *testing.T, after string) string {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)
	put("flags/a.yaml", namedFlagDoc("fa", 1))
	put("flags/b.yaml", namedFlagDoc("fb", 2))
	put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
		"  - {key: flags/b.yaml}\n"))

	doc := fileDocQuiet(dir, filepath.Join(t.TempDir(), "cache"))
	first := startFlags(t, doc, secretOptions(nil), &flagStore{bubble: true})
	first.awaitGeneration(t, 1)
	require.Equal(t, map[string]string{"fa": "1", "fb": "2"}, first.answers(keyOne, "fa", "fb"))
	stop(t, first)

	if after != "" {
		put("flagsets/one.yaml", []byte(after))
	}

	require.NoError(t, os.Remove(filepath.Join(dir, "flags", "b.yaml")))

	return doc
}

// A restart while a flag file of a flag set file is gone keeps the flags of its last good content; a flag file that the
// flag set file stopped listing between two runs is not served after the restart, also when the cache still holds what
// it served: the restored content seeds only the files the definition names.
func TestCore_Restart_FlagSetFileFailingFile(t *testing.T) {
	t.Parallel()

	type row struct {
		// after is the flag set file the restarts read; empty keeps the one of the first run
		after       string
		wantServed  map[string]string
		wantInvalid []flagdata.Problem
	}

	rows(t, map[string]row{
		"the file is gone and still listed": {
			wantServed: map[string]string{"fa": "1", "fb": "2"},
			wantInvalid: []flagdata.Problem{{
				File:         "control/flagsets/one.yaml / flags control/flags/b.yaml",
				Reason:       "flags control/flags/b.yaml: the object does not exist",
				Kind:         flagdata.ProblemMissing,
				KeptPrevious: true,
			}},
		},
		"the file is gone and not listed": {
			after:      "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n",
			wantServed: map[string]string{"fa": "1", "fb": notServed},
		},
	}, func(t *testing.T, tt row) {
		t.Helper()
		doc := restartBothFiles(t, tt.after)

		for range 2 {
			run := startFlags(t, doc, secretOptions(nil), &flagStore{bubble: true})
			run.poll(t)
			assert.Equal(t, tt.wantServed, run.answers(keyOne, "fa", "fb"))
			assert.Equal(t, tt.wantInvalid, run.invalid())
			stop(t, run)
		}
	})
}

// A segments file that is gone after a restart keeps its last good segments: a member of the segment still gets the
// segment's variation, and the flag set is served.
func TestCore_Restart_SegmentsFileKeepsLastGood(t *testing.T) {
	t.Parallel()

	type row struct {
		damage      func(t *testing.T, r *sectionRig)
		wantInvalid []flagdata.Problem
	}

	rows(t, map[string]row{
		caseMissing: {
			damage: func(t *testing.T, r *sectionRig) {
				t.Helper()
				r.remove(t, segmentsFile)
			},
			wantInvalid: []flagdata.Problem{{
				File: sectionFile + " / segments src/s.yaml", Reason: segmentsGone,
				Kind: flagdata.ProblemMissing, KeptPrevious: true,
			}},
		},
		caseInvalid: {
			damage: func(_ *testing.T, r *sectionRig) { r.put(segmentsFile, []byte(brokenSegments)) },
			wantInvalid: []flagdata.Problem{{
				File: sectionFile + " / segments src/s.yaml", Reason: segmentsBroken,
				Kind: flagdata.ProblemInvalid, KeptPrevious: true,
			}},
		},
	}, func(t *testing.T, tt row) {
		t.Helper()
		dir := t.TempDir()
		cacheDir := filepath.Join(t.TempDir(), "cache")

		put := filePut(t, dir)
		put(sectA, fmt.Appendf(nil, queryFlag, 1))
		put(segmentsFile, []byte(segmentsA))

		first := restartSection(t, dir, cacheDir, []string{sectA}, []string{segmentsFile})
		first.wantValue(t, "f", 1)
		stop(t, first.rig)

		tt.damage(t, first)

		run := restartSection(t, dir, cacheDir, []string{sectA}, []string{segmentsFile})
		run.wantValue(t, "f", 1)
		run.poll(t)
		assert.Equal(t, tt.wantInvalid, run.invalid())

		run.put(segmentsFile, []byte(segmentsA))

		for range missingSkip + 1 {
			if len(run.invalid()) == 0 {
				break
			}

			run.poll(t)
		}

		wantWell(t, run.rig)
	})
}

// At a cold start a segments file that is missing or invalid refuses the flag set, whether the flags section or a flag
// set file names it: flags that name its segments would answer their default to real users. It is served when the file
// loads.
func TestCore_SegmentsFileColdStartRefuses(t *testing.T) {
	t.Parallel()

	type row struct {
		files       map[string][]byte
		doc         func(dir string) string
		apiKey      string
		fixKey      string
		wantInvalid []flagdata.Problem
	}

	const (
		setPath = "control/flagsets/one.yaml"
		segCtl  = "segments control/segments/s.yaml: "
	)

	flagA := fmt.Appendf(nil, queryFlag, 1)
	flagSetDoc := func(dir string) string { return fileDocQuiet(dir, "") }
	section := func(dir string) string { return sectionDoc(dir, "", []string{sectA}, []string{segmentsFile}) }
	setFiles := func(extra map[string][]byte) map[string][]byte {
		files := map[string][]byte{"flags/a.yaml": flagA, "flagsets/one.yaml": []byte(
			"name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\nsegments:\n  - {key: segments/s.yaml}\n")}
		maps.Copy(files, extra)

		return files
	}
	problem := func(file, reason string) []flagdata.Problem {
		return []flagdata.Problem{{File: file, Reason: reason, Kind: flagdata.ProblemInvalid}}
	}

	rows(t, map[string]row{
		"flags section and missing segments file": {
			doc: section, fixKey: segmentsFile, files: map[string][]byte{sectA: flagA},
			wantInvalid: problem(sectionFile, segmentsGone),
		},
		"flags section and invalid segments file": {
			doc: section, fixKey: segmentsFile,
			files:       map[string][]byte{sectA: flagA, segmentsFile: []byte(brokenSegments)},
			wantInvalid: problem(sectionFile, "segments src/s.yaml: "+segmentsBroken),
		},
		"flag set file and missing segments file": {
			doc: flagSetDoc, apiKey: keyOne, fixKey: segmentsKey, files: setFiles(nil),
			wantInvalid: problem(setPath, segCtl+"the object does not exist"),
		},
		"flag set file and invalid segments file": {
			doc: flagSetDoc, apiKey: keyOne, fixKey: segmentsKey,
			files:       setFiles(map[string][]byte{segmentsKey: []byte(brokenSegments)}),
			wantInvalid: problem(setPath, segCtl+segmentsBroken),
		},
	}, func(t *testing.T, tt row) {
		t.Helper()
		dir := t.TempDir()
		put := filePut(t, dir)

		for key, body := range tt.files {
			put(key, body)
		}

		harness := startFlags(t, tt.doc(dir), secretOptions(nil), &flagStore{bubble: true})
		harness.poll(t)

		_, route := harness.core.Holder().Load().Route(tt.apiKey)
		assert.Equal(t, flagruntime.RouteUnknown, route)
		assert.Equal(t, map[string]string{"f": notServed}, harness.answers(tt.apiKey, "f"))
		assert.Equal(t, tt.wantInvalid, harness.invalid())

		put(tt.fixKey, []byte(segmentsA))

		for range missingSkip + 1 {
			if _, r := harness.core.Holder().Load().Route(tt.apiKey); r == flagruntime.RouteFlagSet {
				break
			}

			harness.poll(t)
		}

		_, route = harness.core.Holder().Load().Route(tt.apiKey)
		require.Equal(t, flagruntime.RouteFlagSet, route)
		assert.Equal(t, map[string]string{"f": "1"}, harness.answers(tt.apiKey, "f"))
		wantWell(t, harness)
	})
}
