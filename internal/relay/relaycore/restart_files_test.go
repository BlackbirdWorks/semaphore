package relaycore_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	queryFlag = "f:\n  variations: {on: %d, off: 0}\n  targeting:\n" +
		"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"
	brokenSegments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: [\n"
	segmentsFile   = "s.yaml"
	caseMissing    = "missing"
	caseInvalid    = "invalid"
)

// restartSection starts a core on a directory with a cache directory; a second call is the restart.
func restartSection(t *testing.T, dir, cacheDir string, flagKeys, segmentKeys []string) *sectionRig {
	t.Helper()

	opts := secretOptions(map[string]string{hookEnv: unservedHook})
	doc := sectionDoc(dir, cacheDir, flagKeys, segmentKeys)

	return &sectionRig{rig: startFlags(t, doc, opts, &flagStore{bubble: true}), dir: dir, put: filePut(t, dir)}
}

// wantWell polls the source until the status lists no problem of a file (a missing file is asked for again after a few
// passes).
func wantWell(t *testing.T, harness *rig) {
	t.Helper()

	for range sectionPolls {
		if len(harness.core.Status().FlagSources.Data.Invalid) == 0 {
			return
		}

		harness.poll(t)
	}

	assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid)
}

// wantKept waits for the status to list the problems of the files, and checks whether each is served from its last good
// content.
func wantKept(t *testing.T, harness *rig, wantKept bool) {
	t.Helper()

	synctest.Wait()

	invalid := harness.core.Status().FlagSources.Data.Invalid
	require.NotEmpty(t, invalid)

	for i := range invalid {
		assert.Equal(t, wantKept, invalid[i].KeptPrevious)
	}
}

// evalByKey evaluates a flag for a user through the flag set of the API key key-one; nil when it is not served.
func evalByKey(harness *rig, name string) any {
	set, _ := harness.core.Holder().Load().Route("key-one")
	if set == nil {
		return nil
	}

	res, err := harness.core.Evaluator().
		RawVariation(context.Background(), set, name, ffcontext.NewEvaluationContext("user"), nil)
	if err != nil {
		return nil
	}

	return res.Value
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

		// two restarts in a row: the second reads what the first wrote
		for range 2 {
			run := restartSection(t, dir, cacheDir, keys, nil)
			run.wantValue(t, "fa", 1)
			run.wantValue(t, "fb", 2)
			run.poll(t)
			wantKept(t, run.rig, true)
			assert.Equal(t, 2, run.core.Status().FlagSources.Data.Flags)
			stop(t, run.rig)
		}

		run := restartSection(t, dir, cacheDir, keys, nil)
		run.put(sectB, namedFlagDoc("fb", 7))
		run.wantValue(t, "fb", 7)
		run.wantValue(t, "fa", 1)
	})
}

// served is what the flag set of the API key key-one answers for the flags, as strings; "<nil>" is not served.
func served(harness *rig, names ...string) map[string]string {
	got := make(map[string]string, len(names))

	for _, name := range names {
		got[name] = fmt.Sprint(evalByKey(harness, name))
	}

	return got
}

// restartBothFiles runs a core on a flag set file that names two flag files until it serves both and stops it; then it
// writes the flag set file after (when it is not empty) and removes the second flag file. The restarts of the test read
// the returned bootstrap file.
func restartBothFiles(t *testing.T, after string) (string, bootstrap.LoadOptions) {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)
	put("flags/a.yaml", namedFlagDoc("fa", 1))
	put("flags/b.yaml", namedFlagDoc("fb", 2))
	put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
		"  - {key: flags/b.yaml}\n"))

	opts := secretOptions(map[string]string{hookEnv: unservedHook})
	doc := fileDoc(dir, filepath.Join(t.TempDir(), "cache"))

	first := startFlags(t, doc, opts, &flagStore{bubble: true})

	for range sectionPolls {
		if evalByKey(first, "fb") != nil {
			break
		}

		first.poll(t)
	}

	require.Equal(t, map[string]string{"fa": "1", "fb": "2"}, served(first, "fa", "fb"))
	stop(t, first)

	if after != "" {
		put("flagsets/one.yaml", []byte(after))
	}

	require.NoError(t, os.Remove(filepath.Join(dir, "flags", "b.yaml")))

	return doc, opts
}

// A restart while a flag file of a flag set file is gone keeps the flags of its last good content; a flag file that the
// flag set file stopped listing between two runs is not served after the restart, also when the cache still holds what
// it served: the restored content seeds only the files the definition names.
func TestCore_Restart_FlagSetFileFailingFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want map[string]string
		// after is the flag set file the restarts read; empty keeps the one of the first run
		after string
		name  string
		// wantKept says that the file that is gone is a problem that the status lists, served from its last good content
		wantKept bool
	}{
		{
			name: "the file is gone and still listed", want: map[string]string{"fa": "1", "fb": "2"}, wantKept: true,
		},
		{
			name:  "the file is gone and not listed",
			after: "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n",
			want:  map[string]string{"fa": "1", "fb": "<nil>"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				doc, opts := restartBothFiles(t, tt.after)

				for range 2 {
					run := startFlags(t, doc, opts, &flagStore{bubble: true})
					run.poll(t)
					assert.Equal(t, tt.want, served(run, "fa", "fb"))

					if tt.wantKept {
						wantKept(t, run, true)
					} else {
						assert.Empty(t, run.core.Status().FlagSources.Data.Invalid)
					}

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

	for name, damage := range map[string]func(*testing.T, *sectionRig){
		caseMissing: func(t *testing.T, r *sectionRig) {
			t.Helper()
			r.remove(t, segmentsFile)
		},
		caseInvalid: func(_ *testing.T, r *sectionRig) { r.put(segmentsFile, []byte(brokenSegments)) },
	} {
		t.Run(name, func(t *testing.T) {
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

				damage(t, first)

				run := restartSection(t, dir, cacheDir, []string{sectA}, []string{segmentsFile})
				run.wantValue(t, "f", 1)
				run.poll(t)
				wantKept(t, run.rig, true)

				run.put(segmentsFile, []byte(segmentsA))
				run.poll(t)
				wantWell(t, run.rig)
			})
		})
	}
}

// At a cold start a segments file that is missing or invalid refuses the flag set: flags that name its segments would
// answer their default to real users. It is served when the file loads.
func TestCore_FlagsSection_SegmentsFileColdStartRefuses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files map[string][]byte
		name  string
	}{
		{name: caseMissing, files: map[string][]byte{sectA: fmt.Appendf(nil, queryFlag, 1)}},
		{
			name:  caseInvalid,
			files: map[string][]byte{sectA: fmt.Appendf(nil, queryFlag, 1), segmentsFile: []byte(brokenSegments)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				sect := newSection(t, []string{sectA}, []string{segmentsFile}, tt.files)

				sect.wantValue(t, "f", nil)
				assert.Equal(t, flagruntime.RouteUnknown, routeOf(sect))
				wantKept(t, sect.rig, false)

				sect.put(segmentsFile, []byte(segmentsA))
				sect.wantValue(t, "f", 1)
				assert.Equal(t, flagruntime.RouteFlagSet, routeOf(sect))
				wantWell(t, sect.rig)
			})
		})
	}
}

// The same refusal for a flag set file that names a segments file that never loaded.
func TestCore_FlagSetFile_SegmentsFileColdStartRefuses(t *testing.T) {
	t.Parallel()

	for name, segments := range map[string]string{caseMissing: "", caseInvalid: brokenSegments} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				put := filePut(t, dir)
				put("flags/a.yaml", fmt.Appendf(nil, queryFlag, 1))
				put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
					"segments:\n  - {key: segments/s.yaml}\n"))

				if segments != "" {
					put("segments/s.yaml", []byte(segments))
				}

				opts := secretOptions(map[string]string{hookEnv: unservedHook})
				harness := startFlags(t, fileDoc(dir, ""), opts, &flagStore{bubble: true})

				harness.poll(t)
				_, route := harness.core.Holder().Load().Route("key-one")
				assert.Equal(t, flagruntime.RouteUnknown, route)
				wantKept(t, harness, false)

				put("segments/s.yaml", []byte(segmentsA))

				for range sectionPolls {
					if _, route = harness.core.Holder().Load().Route("key-one"); route == flagruntime.RouteFlagSet {
						break
					}

					harness.poll(t)
				}

				assert.Equal(t, flagruntime.RouteFlagSet, route)
			})
		})
	}
}
