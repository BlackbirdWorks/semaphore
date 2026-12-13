package relaycore_test

import (
	"context"
	"fmt"
	"maps"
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

// namedFlagDoc is a flag file with the flag name, valued v.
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
	opts := secretOptions(nil)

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

// flag evaluates a flag of the flag set that the API key reaches (empty: the default flag set) for a user; ok is false
// when the flag set or the flag is not served.
func (r *rig) flag(apiKey, name string) (any, bool) {
	set, _ := r.core.Holder().Load().Route(apiKey)
	if set == nil {
		return nil, false
	}

	res, err := r.core.Evaluator().
		RawVariation(context.Background(), set, name, ffcontext.NewEvaluationContext("user"), nil)
	if err != nil {
		return nil, false
	}

	return res.Value, true
}

// answers is what the flag set of the API key answers for the flags, as strings; notServed is not served.
func (r *rig) answers(apiKey string, names ...string) map[string]string {
	got := make(map[string]string, len(names))

	for _, name := range names {
		value, _ := r.flag(apiKey, name)
		got[name] = fmt.Sprint(value)
	}

	return got
}

// pollUntil makes rounds until the condition holds; a missing file is asked for again after at most eight passes, so
// the bound is a failure bound, never a pause.
func (r *rig) pollUntil(t *testing.T, what string, ok func() bool) {
	t.Helper()

	for range sectionPolls {
		if ok() {
			return
		}

		r.poll(t)
	}

	require.True(t, ok(), what)
}

// wantValue polls the file source until the flag of the default flag set evaluates to the value (nil: not served).
func (s *sectionRig) wantValue(t *testing.T, name string, want any) {
	t.Helper()

	wantText := fmt.Sprint(want)

	s.pollUntil(t, "flag "+name+" serves "+wantText, func() bool {
		got, _ := s.flag("", name)

		return fmt.Sprint(got) == wantText
	})
}

// wantServed polls the file source until the default flag set answers as wanted for each flag of it.
func (s *sectionRig) wantServed(t *testing.T, want map[string]string) {
	t.Helper()

	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
	}

	s.pollUntil(t, "the flags are served", func() bool { return maps.Equal(want, s.answers("", names...)) })
	assert.Equal(t, want, s.answers("", names...))
}

// Cold start with one file of three that does not load (it is missing, or it does not parse): the other two are served
// and the relay is ready. The file contributes nothing and does not block; it comes in when it loads.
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

				want := map[string]string{"fa": "1", "fc": "3", "fl": notServed}
				assert.Equal(t, want, sect.answers("", "fa", "fc", "fl"))

				data := sect.core.Status().FlagSources.Data
				assert.True(t, data.Ready)
				assert.Equal(t, 2, data.Flags)

				sect.put(tt.key, namedFlagDoc("fl", 5))
				sect.wantServed(t, map[string]string{"fa": "1", "fc": "3", "fl": "5"})
			})
		})
	}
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

				sect.wantServed(t, map[string]string{"fa": "10", "fb": "2", "fc": "3"})

				// the failed file recovers with new content
				_, statErr := os.Stat(filepath.Join(sect.dir, sectB))
				if statErr == nil {
					require.NoError(t, os.Chmod(filepath.Join(sect.dir, sectB), 0o600))
				}

				sect.put(sectB, namedFlagDoc("fb", 20))
				sect.wantServed(t, map[string]string{"fa": "10", "fb": "20", "fc": "3"})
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

		opts := secretOptions(nil)
		doc := "version: 2\nconnections:\n  src: {type: file, path: " + sect.dir + "}\nflags:\n  sources:\n" +
			"    - {connection: src, key: a.yaml}\nflagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"
		require.NoError(t, sect.core.Reload(parse(t, doc, opts)))

		sect.wantServed(t, map[string]string{"fa": "1", "fb": notServed})
		_, route := sect.core.Holder().Load().Route("")
		assert.Equal(t, flagruntime.RouteFlagSet, route)
	})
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

		harness := startFlags(t, fileDocQuiet(dir, ""), secretOptions(nil), &flagStore{bubble: true})
		harness.pollUntil(t, "the readable files are served", func() bool {
			return harness.answers(keyOne, "fa")["fa"] != notServed
		})

		want := map[string]string{"fa": "1", "fc": "3", "fl": notServed}
		assert.Equal(t, want, harness.answers(keyOne, "fa", "fc", "fl"))
		assert.True(t, harness.core.Status().FlagSources.Data.Ready)

		put("flags/late.yaml", namedFlagDoc("fl", 5))
		harness.pollUntil(t, "the late file joins", func() bool {
			return harness.answers(keyOne, "fl")["fl"] != notServed
		})

		assert.Equal(t, map[string]string{"fa": "1", "fc": "3", "fl": "5"}, harness.answers(keyOne, "fa", "fc", "fl"))
	})
}
