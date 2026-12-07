package relaycore_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	// sectionPolls bounds the passes a test waits for a state that must come (a missing file is asked for again after
	// at most eight passes); it is a failure bound, never a pause.
	sectionPolls = 12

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
	dir string
	put func(string, []byte)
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

	var doc strings.Builder

	doc.WriteString("version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\nflags:\n  sources:\n")

	for _, key := range flagKeys {
		doc.WriteString("    - {connection: src, key: " + key + "}\n")
	}

	if len(segmentKeys) > 0 {
		doc.WriteString("  segments:\n")

		for _, key := range segmentKeys {
			doc.WriteString("    - {connection: src, key: " + key + "}\n")
		}
	}

	doc.WriteString("flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n")

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})

	return &sectionRig{rig: startFlags(t, doc.String(), opts, &flagStore{}), dir: dir, put: put}
}

func (s *sectionRig) remove(t *testing.T, key string) {
	t.Helper()
	require.NoError(t, os.Remove(filepath.Join(s.dir, key)))
}

// eval evaluates the flag of the default flag set for a user; ok is false when the set or the flag is not served.
func (s *sectionRig) eval(name, user string) (any, bool) {
	set, _ := s.core.Holder().Load().Route("")
	if set == nil {
		return nil, false
	}

	res, err := s.core.Evaluator().RawVariation(context.Background(), set, name, ffcontext.NewEvaluationContext(user), nil)
	if err != nil {
		return nil, false
	}

	return res.Value, true
}

// wantValue polls the file source until the flag evaluates to the value (or is not served, for nil).
func (s *sectionRig) wantValue(t *testing.T, name string, want any) {
	t.Helper()

	for range sectionPolls {
		got, ok := s.eval(name, "user")
		if (want == nil && !ok) || (want != nil && ok && fmt.Sprint(got) == fmt.Sprint(want)) {
			return
		}

		s.poll(t)
	}

	got, ok := s.eval(name, "user")
	require.FailNow(t, "flag value", "flag %s: want %v, got %v (served %v)", name, want, got, ok)
}

// Cold start with one file of three missing: the other two are served and the relay is ready.
func TestCore_FlagsSection_ColdStartMissingFile(t *testing.T) {
	t.Parallel()

	rg := newSection(t, []string{"a.yaml", "gone.yaml", "c.yaml"}, nil,
		map[string][]byte{"a.yaml": namedFlagDoc("fa", 1), "c.yaml": namedFlagDoc("fc", 3)})

	rg.wantValue(t, "fa", 1)
	rg.wantValue(t, "fc", 3)

	data := rg.core.Status().FlagSources.Data
	assert.True(t, data.Ready)
	assert.Equal(t, 2, data.Flags)
}

// Cold start with one file that does not parse: the other files are served.
func TestCore_FlagsSection_ColdStartParseError(t *testing.T) {
	t.Parallel()

	rg := newSection(t, []string{"a.yaml", "bad.yaml", "c.yaml"}, nil,
		map[string][]byte{"a.yaml": namedFlagDoc("fa", 1), "bad.yaml": []byte(brokenFile), "c.yaml": namedFlagDoc("fc", 3)})

	rg.wantValue(t, "fa", 1)
	rg.wantValue(t, "fc", 3)

	data := rg.core.Status().FlagSources.Data
	assert.True(t, data.Ready)
	assert.Equal(t, 2, data.Flags)
}

// A file that never loaded contributes nothing and does not block: it comes in when it appears.
func TestCore_FlagsSection_NeverLoadedFileJoinsWhenItAppears(t *testing.T) {
	t.Parallel()

	rg := newSection(t, []string{"a.yaml", "late.yaml"}, nil, map[string][]byte{"a.yaml": namedFlagDoc("fa", 1)})

	rg.wantValue(t, "fa", 1)
	rg.wantValue(t, "fl", nil)

	rg.put("late.yaml", namedFlagDoc("fl", 5))
	rg.wantValue(t, "fl", 5)
	rg.wantValue(t, "fa", 1)
}

// Later failures of one file: another file's change is served, the failed file keeps its last good flags, and its
// recovery is served.
func TestCore_FlagsSection_LaterFailureKeepsLastGood(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fail func(t *testing.T, rg *sectionRig)
		name string
	}{
		{name: "missing", fail: func(t *testing.T, rg *sectionRig) { rg.remove(t, "b.yaml") }},
		{name: "parse error", fail: func(_ *testing.T, rg *sectionRig) { rg.put("b.yaml", []byte(brokenFile)) }},
		{name: "unreadable", fail: func(t *testing.T, rg *sectionRig) {
			require.NoError(t, os.Chmod(filepath.Join(rg.dir, "b.yaml"), 0o000))
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rg := newSection(t, []string{"a.yaml", "b.yaml", "c.yaml"}, nil, map[string][]byte{
				"a.yaml": namedFlagDoc("fa", 1), "b.yaml": namedFlagDoc("fb", 2), "c.yaml": namedFlagDoc("fc", 3),
			})
			rg.wantValue(t, "fb", 2)

			test.fail(t, rg)
			rg.put("a.yaml", namedFlagDoc("fa", 10))

			rg.wantValue(t, "fa", 10)
			rg.wantValue(t, "fb", 2)
			rg.wantValue(t, "fc", 3)

			// the failed file recovers with new content
			if _, err := os.Stat(filepath.Join(rg.dir, "b.yaml")); err == nil {
				require.NoError(t, os.Chmod(filepath.Join(rg.dir, "b.yaml"), 0o600))
			}

			rg.put("b.yaml", namedFlagDoc("fb", 20))
			rg.wantValue(t, "fb", 20)
			rg.wantValue(t, "fa", 10)
		})
	}
}

// A flag in two files: the later file wins. When the later file fails, its last good definition still wins; the earlier
// file must not take over.
func TestCore_FlagsSection_DuplicateKeepsPrecedenceWhenTheWinnerFails(t *testing.T) {
	t.Parallel()

	rg := newSection(t, []string{"a.yaml", "b.yaml"}, nil,
		map[string][]byte{"a.yaml": namedFlagDoc("dup", 1), "b.yaml": namedFlagDoc("dup", 2)})
	rg.wantValue(t, "dup", 2)

	rg.put("b.yaml", []byte(brokenFile))
	rg.put("a.yaml", namedFlagDoc("dup", 11))
	rg.poll(t)
	rg.poll(t)
	rg.wantValue(t, "dup", 2)

	rg.remove(t, "b.yaml")
	rg.put("a.yaml", namedFlagDoc("dup", 12))
	rg.poll(t)
	rg.poll(t)
	rg.wantValue(t, "dup", 2)

	rg.put("b.yaml", namedFlagDoc("dup", 3))
	rg.wantValue(t, "dup", 3)
}

// The segments files of the section follow the same rule.
func TestCore_FlagsSection_SegmentsFileFailureKeepsLastGood(t *testing.T) {
	t.Parallel()

	query := "f:\n  variations: {on: %d, off: 0}\n  targeting:\n" +
		"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"
	rg := newSection(t, []string{"a.yaml"}, []string{"s.yaml", "gone.yaml"},
		map[string][]byte{"a.yaml": fmt.Appendf(nil, query, 1), "s.yaml": []byte(segmentsA)})

	// the missing segments file does not hold the set back
	rg.wantValue(t, "f", 1)

	rg.put("s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments: [\n"))
	rg.put("a.yaml", fmt.Appendf(nil, query, 2))
	rg.wantValue(t, "f", 2)

	// the segments of the failed file are the last good ones: the user is still a member
	rg.poll(t)
	rg.wantValue(t, "f", 2)
}

// A file that leaves the section is dropped at once, with its last good flags.
func TestCore_FlagsSection_RemovedFileIsDropped(t *testing.T) {
	t.Parallel()

	rg := newSection(t, []string{"a.yaml", "b.yaml"}, nil,
		map[string][]byte{"a.yaml": namedFlagDoc("fa", 1), "b.yaml": namedFlagDoc("fb", 2)})
	rg.wantValue(t, "fb", 2)

	rg.remove(t, "b.yaml")
	rg.poll(t)
	rg.wantValue(t, "fb", 2)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	doc := "version: 2\nconnections:\n  src: {type: file, path: " + rg.dir + "}\nflags:\n  sources:\n" +
		"    - {connection: src, key: a.yaml}\nflagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"
	require.NoError(t, rg.core.Reload(parse(t, doc, opts)))

	rg.wantValue(t, "fb", nil)
	rg.wantValue(t, "fa", 1)
	assert.Equal(t, flagruntime.RouteFlagSet, routeOf(rg))
}

func routeOf(rg *sectionRig) flagruntime.Route {
	_, route := rg.core.Holder().Load().Route("")

	return route
}

// The same holds for a flag set file that names several flag files: the files that read are served, the missing one
// joins when it appears.
func TestCore_FlagSetFile_MissingFileDoesNotHoldTheOthers(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)
	put("flags/a.yaml", namedFlagDoc("fa", 1))
	put("flags/c.yaml", namedFlagDoc("fc", 3))
	put("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"+
		"  - {key: flags/late.yaml}\n  - {key: flags/c.yaml}\n"))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	harness := startFlags(t, fileDoc(dir, ""), opts, &flagStore{})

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
		if _, ok := evalOne("fa"); ok {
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
		if _, ok := evalOne("fl"); ok {
			break
		}

		harness.poll(t)
	}

	got, ok = evalOne("fl")
	assert.True(t, ok)
	assert.EqualValues(t, 5, got)
}
