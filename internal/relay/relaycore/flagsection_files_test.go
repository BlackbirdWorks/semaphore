package relaycore_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	// sectionPolls bounds the passes a test waits for a state that must come (a missing file is asked for again after
	// at most eight passes); it is a failure bound, never a pause.
	sectionPolls = 12

	sectA      = "a.yaml"
	sectB      = "b.yaml"
	sectC      = "c.yaml"
	brokenFile = "f:\n  variations: [\n"
	segmentsA  = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [user]\n"
)

// flagDoc is a flag file with the flag name, valued v.
func namedFlagDoc(name string, value int) []byte {
	return fmt.Appendf(nil, "%s:\n  variations:\n    v: %d\n  defaultRule:\n    variation: v\n", name, value)
}

// sectionRig is a core whose flags section names the files in order; the files live in a directory.
type sectionRig struct {
	*rig

	put func(string, []byte)
	dir string
}

// newSection starts a core whose flags section lists the flag files (keys of the directory) and the segments files, in
// that order. A file that is not put yet is missing. It waits for the end of the first round.
func newSection(t *testing.T, flagKeys, segmentKeys []string, files map[string][]byte) *sectionRig {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)

	for key, body := range files {
		put(key, body)
	}

	doc := sectionDoc(dir, "", flagKeys, segmentKeys)
	opts := secretOptions(map[string]string{hookEnv: unservedHook})

	return &sectionRig{rig: startFlags(t, doc, opts, &flagStore{bubble: true}), dir: dir, put: put}
}

// sectionDoc is a bootstrap file whose flags section lists the flag files and the segments files, in that order.
func sectionDoc(dir, cacheDir string, flagKeys, segmentKeys []string) string {
	var doc strings.Builder

	_, _ = doc.WriteString("version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\nflags:\n  sources:\n")

	for _, key := range flagKeys {
		_, _ = doc.WriteString("    - {connection: src, key: " + key + "}\n")
	}

	if len(segmentKeys) > 0 {
		_, _ = doc.WriteString("  segments:\n")

		for _, key := range segmentKeys {
			_, _ = doc.WriteString("    - {connection: src, key: " + key + "}\n")
		}
	}

	_, _ = doc.WriteString("flagSets:\n  jitter: 0\n")

	if cacheDir != "" {
		_, _ = doc.WriteString("cacheDir: " + cacheDir + "\n")
	}

	_, _ = doc.WriteString("exporters:\n  tracked: {kind: log}\n")

	return doc.String()
}

func (s *sectionRig) remove(t *testing.T, key string) {
	t.Helper()
	require.NoError(t, os.Remove(filepath.Join(s.dir, key)))
}

// eval evaluates the flag of the default flag set for a user; ok is false when the set or the flag is not served.
func (s *sectionRig) eval(name string) (any, bool) {
	set, _ := s.core.Holder().Load().Route("")
	if set == nil {
		return nil, false
	}

	res, err := s.core.Evaluator().
		RawVariation(context.Background(), set, name, ffcontext.NewEvaluationContext("user"), nil)
	if err != nil {
		return nil, false
	}

	return res.Value, true
}

// wantValue polls the file source until the flag evaluates to the value (or is not served, for nil).
func (s *sectionRig) wantValue(t *testing.T, name string, want any) {
	t.Helper()

	for range sectionPolls {
		got, ok := s.eval(name)
		if (want == nil && !ok) || (want != nil && ok && fmt.Sprint(got) == fmt.Sprint(want)) {
			return
		}

		s.poll(t)
	}

	got, ok := s.eval(name)
	require.FailNow(t, "flag value", "flag %s: want %v, got %v (served %v)", name, want, got, ok)
}

// Cold start with one file of three that does not load (it is missing, or it does not parse): the other two are served
// and the relay is ready.
func TestCore_FlagsSection_ColdStartFailingFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files map[string][]byte
		name  string
		key   string
	}{
		{name: caseMissing, key: "gone.yaml", files: map[string][]byte{}},
		{name: "parse error", key: "bad.yaml", files: map[string][]byte{"bad.yaml": []byte(brokenFile)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				tt.files[sectA] = namedFlagDoc("fa", 1)
				tt.files[sectC] = namedFlagDoc("fc", 3)

				sect := newSection(t, []string{sectA, tt.key, sectC}, nil, tt.files)

				got := map[string]string{}

				for _, name := range []string{"fa", "fc"} {
					value, _ := sect.eval(name)
					got[name] = fmt.Sprint(value)
				}

				assert.Equal(t, map[string]string{"fa": "1", "fc": "3"}, got)

				data := sect.core.Status().FlagSources.Data
				assert.True(t, data.Ready)
				assert.Equal(t, 2, data.Flags)
			})
		})
	}
}

// A file that never loaded contributes nothing and does not block: it comes in when it appears.
func TestCore_FlagsSection_NeverLoadedFileJoinsWhenItAppears(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		sect := newSection(t, []string{sectA, "late.yaml"}, nil, map[string][]byte{sectA: namedFlagDoc("fa", 1)})

		sect.wantValue(t, "fa", 1)
		sect.wantValue(t, "fl", nil)

		sect.put("late.yaml", namedFlagDoc("fl", 5))
		sect.wantValue(t, "fl", 5)
		sect.wantValue(t, "fa", 1)
	})
}

// Later failures of one file: another file's change is served, the failed file keeps its last good flags, and its
// recovery is served.
func TestCore_FlagsSection_LaterFailureKeepsLastGood(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fail func(t *testing.T, sect *sectionRig)
		name string
	}{
		{name: caseMissing, fail: func(t *testing.T, sect *sectionRig) {
			t.Helper()
			sect.remove(t, sectB)
		}},
		{name: "parse error", fail: func(t *testing.T, sect *sectionRig) {
			t.Helper()
			sect.put(sectB, []byte(brokenFile))
		}},
		{name: "unreadable", fail: func(t *testing.T, sect *sectionRig) {
			t.Helper()

			require.NoError(t, os.Chmod(filepath.Join(sect.dir, sectB), 0o000))
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				sect := newSection(t, []string{sectA, sectB, sectC}, nil, map[string][]byte{
					sectA: namedFlagDoc("fa", 1), sectB: namedFlagDoc("fb", 2), sectC: namedFlagDoc("fc", 3),
				})
				sect.wantValue(t, "fb", 2)

				test.fail(t, sect)
				sect.put(sectA, namedFlagDoc("fa", 10))

				sect.wantValue(t, "fa", 10)
				sect.wantValue(t, "fb", 2)
				sect.wantValue(t, "fc", 3)

				// the failed file recovers with new content
				_, statErr := os.Stat(filepath.Join(sect.dir, sectB))
				if statErr == nil {
					require.NoError(t, os.Chmod(filepath.Join(sect.dir, sectB), 0o600))
				}

				sect.put(sectB, namedFlagDoc("fb", 20))
				sect.wantValue(t, "fb", 20)
				sect.wantValue(t, "fa", 10)
			})
		})
	}
}

// A flag in two files: the later file wins. When the later file fails, its last good definition still wins; the earlier
// file must not take over.
func TestCore_FlagsSection_DuplicateKeepsPrecedenceWhenTheWinnerFails(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		sect := newSection(t, []string{sectA, sectB}, nil,
			map[string][]byte{sectA: namedFlagDoc("dup", 1), sectB: namedFlagDoc("dup", 2)})
		sect.wantValue(t, "dup", 2)

		sect.put(sectB, []byte(brokenFile))
		sect.put(sectA, namedFlagDoc("dup", 11))
		sect.poll(t)
		sect.poll(t)
		sect.wantValue(t, "dup", 2)

		sect.remove(t, sectB)
		sect.put(sectA, namedFlagDoc("dup", 12))
		sect.poll(t)
		sect.poll(t)
		sect.wantValue(t, "dup", 2)

		sect.put(sectB, namedFlagDoc("dup", 3))
		sect.wantValue(t, "dup", 3)
	})
}

// The segments files of the section follow the same rule.
func TestCore_FlagsSection_SegmentsFileFailureKeepsLastGood(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		query := "f:\n  variations: {on: %d, off: 0}\n  targeting:\n" +
			"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"
		sect := newSection(t, []string{sectA}, []string{"s.yaml"},
			map[string][]byte{sectA: fmt.Appendf(nil, query, 1), "s.yaml": []byte(segmentsA)})

		sect.wantValue(t, "f", 1)

		sect.put("s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments: [\n"))
		sect.put(sectA, fmt.Appendf(nil, query, 2))
		sect.wantValue(t, "f", 2)

		// the segments of the failed file are the last good ones: the user is still a member (the variation of the flag
		// that names the segment, not its default 0)
		sect.poll(t)
		sect.wantValue(t, "f", 2)

		// the file recovers
		sect.put("s.yaml", []byte(strings.Replace(segmentsA, "user", "other", 1)))
		sect.poll(t)
		sect.wantValue(t, "f", 0)
	})
}

// A file that leaves the section is dropped at once, with its last good flags.
func TestCore_FlagsSection_RemovedFileIsDropped(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		sect := newSection(t, []string{sectA, sectB}, nil,
			map[string][]byte{sectA: namedFlagDoc("fa", 1), sectB: namedFlagDoc("fb", 2)})
		sect.wantValue(t, "fb", 2)

		sect.remove(t, sectB)
		sect.poll(t)
		sect.wantValue(t, "fb", 2)

		opts := secretOptions(map[string]string{hookEnv: unservedHook})
		doc := "version: 2\nconnections:\n  src: {type: file, path: " + sect.dir + "}\nflags:\n  sources:\n" +
			"    - {connection: src, key: a.yaml}\nflagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"
		require.NoError(t, sect.core.Reload(parse(t, doc, opts)))

		sect.wantValue(t, "fb", nil)
		sect.wantValue(t, "fa", 1)
		assert.Equal(t, flagruntime.RouteFlagSet, routeOf(sect))
	})
}

func routeOf(sect *sectionRig) flagruntime.Route {
	_, route := sect.core.Holder().Load().Route("")

	return route
}

// The same holds for a flag set file that names several flag files: the files that read are served, the missing one
// joins when it appears.
func TestCore_FlagSetFile_MissingFileDoesNotHoldTheOthers(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)
		put("flags/a.yaml", namedFlagDoc("fa", 1))
		put("flags/c.yaml", namedFlagDoc("fc", 3))
		put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
			"  - {key: flags/late.yaml}\n  - {key: flags/c.yaml}\n"))

		opts := secretOptions(map[string]string{hookEnv: unservedHook})
		harness := startFlags(t, fileDoc(dir, ""), opts, &flagStore{bubble: true})

		evalOne := func(name string) (any, bool) {
			set, _ := harness.core.Holder().Load().Route("key-one")
			if set == nil {
				return nil, false
			}

			res, err := harness.core.Evaluator().
				RawVariation(context.Background(), set, name, ffcontext.NewEvaluationContext("user"), nil)

			return res.Value, err == nil
		}

		for range sectionPolls {
			if _, served := evalOne("fa"); served {
				break
			}

			harness.poll(t)
		}

		got, ok := evalOne("fa")
		assert.True(t, ok)
		assert.EqualValues(t, 1, got)

		got, ok = evalOne("fc")
		assert.True(t, ok)
		assert.EqualValues(t, 3, got)
		assert.True(t, harness.core.Status().FlagSources.Data.Ready)

		put("flags/late.yaml", namedFlagDoc("fl", 5))

		for range sectionPolls {
			if _, served := evalOne("fl"); served {
				break
			}

			harness.poll(t)
		}

		got, ok = evalOne("fl")
		assert.True(t, ok)
		assert.EqualValues(t, 5, got)
	})
}
