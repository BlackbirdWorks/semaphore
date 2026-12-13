package relaycore_test

import (
	"fmt"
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

// wantWell polls the source until the status lists no problem of a file.
func wantWell(t *testing.T, harness *rig) {
	t.Helper()

	harness.pollUntil(t, "no problem is listed", func() bool {
		return len(harness.core.Status().FlagSources.Data.Invalid) == 0
	})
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
	first.pollUntil(t, "both flags are served", func() bool {
		_, ok := first.flag(keyOne, "fb")

		return ok
	})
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

	tests := []struct {
		name string
		// after is the flag set file the restarts read; empty keeps the one of the first run
		after       string
		wantServed  map[string]string
		wantInvalid []flagdata.Problem
	}{
		{
			name:       "the file is gone and still listed",
			wantServed: map[string]string{"fa": "1", "fb": "2"},
			wantInvalid: []flagdata.Problem{{
				File:         "control/flagsets/one.yaml / flags control/flags/b.yaml",
				Reason:       "flags control/flags/b.yaml: the object does not exist",
				Kind:         flagdata.ProblemMissing,
				KeptPrevious: true,
			}},
		},
		{
			name:       "the file is gone and not listed",
			after:      "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n",
			wantServed: map[string]string{"fa": "1", "fb": notServed},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				doc := restartBothFiles(t, tt.after)

				for range 2 {
					run := startFlags(t, doc, secretOptions(nil), &flagStore{bubble: true})
					run.poll(t)
					assert.Equal(t, tt.wantServed, run.answers(keyOne, "fa", "fb"))
					assert.Equal(t, tt.wantInvalid, run.invalid())
					stop(t, run)
				}
			})
		})
	}
}

// A segments file that is gone after a restart keeps its last good segments: a member of the segment still gets the
// segment's variation, and the flag set is served.
func TestCore_Restart_SegmentsFileKeepsLastGood(t *testing.T) {
	t.Parallel()

	tests := []struct {
		damage      func(t *testing.T, r *sectionRig)
		name        string
		wantInvalid []flagdata.Problem
	}{
		{
			name: caseMissing,
			damage: func(t *testing.T, r *sectionRig) {
				t.Helper()
				r.remove(t, segmentsFile)
			},
			wantInvalid: []flagdata.Problem{{
				File: sectionFile + " / segments src/s.yaml", Reason: segmentsGone,
				Kind: flagdata.ProblemMissing, KeptPrevious: true,
			}},
		},
		{
			name:   caseInvalid,
			damage: func(_ *testing.T, r *sectionRig) { r.put(segmentsFile, []byte(brokenSegments)) },
			wantInvalid: []flagdata.Problem{{
				File: sectionFile + " / segments src/s.yaml", Reason: segmentsBroken,
				Kind: flagdata.ProblemInvalid, KeptPrevious: true,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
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
				run.poll(t)
				wantWell(t, run.rig)
			})
		})
	}
}

// At a cold start a segments file that is missing or invalid refuses the flag set, whether the flags section or a flag
// set file names it: flags that name its segments would answer their default to real users. It is served when the file
// loads.
func TestCore_SegmentsFileColdStartRefuses(t *testing.T) {
	t.Parallel()

	fileSetDoc := func(dir string) string { return fileDocQuiet(dir, "") }
	sectionDocOf := func(dir string) string { return sectionDoc(dir, "", []string{sectA}, []string{segmentsFile}) }
	setFile := []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n" +
		"segments:\n  - {key: segments/s.yaml}\n")

	tests := []struct {
		files       map[string][]byte
		doc         func(dir string) string
		name        string
		apiKey      string
		fixKey      string
		wantInvalid []flagdata.Problem
	}{
		{
			name: "flags section and missing segments file", doc: sectionDocOf, fixKey: segmentsFile,
			files: map[string][]byte{sectA: fmt.Appendf(nil, queryFlag, 1)},
			wantInvalid: []flagdata.Problem{{
				File: sectionFile, Reason: segmentsGone, Kind: flagdata.ProblemInvalid,
			}},
		},
		{
			name: "flags section and invalid segments file", doc: sectionDocOf, fixKey: segmentsFile,
			files: map[string][]byte{sectA: fmt.Appendf(nil, queryFlag, 1), segmentsFile: []byte(brokenSegments)},
			wantInvalid: []flagdata.Problem{{
				File: sectionFile, Reason: "segments src/s.yaml: " + segmentsBroken, Kind: flagdata.ProblemInvalid,
			}},
		},
		{
			name: "flag set file and missing segments file", doc: fileSetDoc,
			apiKey: keyOne, fixKey: segmentsKey,
			files: map[string][]byte{"flags/a.yaml": fmt.Appendf(nil, queryFlag, 1), "flagsets/one.yaml": setFile},
			wantInvalid: []flagdata.Problem{{
				File:   "control/flagsets/one.yaml",
				Reason: "segments control/segments/s.yaml: the object does not exist",
				Kind:   flagdata.ProblemInvalid,
			}},
		},
		{
			name: "flag set file and invalid segments file", doc: fileSetDoc,
			apiKey: keyOne, fixKey: segmentsKey,
			files: map[string][]byte{
				"flags/a.yaml": fmt.Appendf(nil, queryFlag, 1), "flagsets/one.yaml": setFile,
				segmentsKey: []byte(brokenSegments),
			},
			wantInvalid: []flagdata.Problem{{
				File: "control/flagsets/one.yaml", Reason: "segments control/segments/s.yaml: " + segmentsBroken,
				Kind: flagdata.ProblemInvalid,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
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
				harness.pollUntil(t, "the flag set is served", func() bool {
					_, route = harness.core.Holder().Load().Route(tt.apiKey)

					return route == flagruntime.RouteFlagSet
				})
				assert.Equal(t, map[string]string{"f": "1"}, harness.answers(tt.apiKey, "f"))
				wantWell(t, harness)
			})
		})
	}
}
