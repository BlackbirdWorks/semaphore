package flagdata_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	goodFlagText = "a:\n  variations: {v: 1, w: 0}\n  defaultRule: {variation: v}\n"
	goodFlagMore = goodFlagText + "b:\n  variations: {v: 2}\n  defaultRule: {variation: v}\n"
	oneFlagText  = "variations: {v: 1}\ndefaultRule: {variation: v}\n"
)

// refusal is a flag file that the relay refuses, with the reason it gives (the text is the one of the version before
// the validation read each file once).
type refusal struct {
	name   string
	body   string
	reason string
}

// reasonOf is the reason that the status gives for the flag set file, or "" when it is not invalid.
func reasonOf(status *flagdata.Status) (string, bool) {
	for _, p := range status.Invalid {
		if p.File == connSrc+"/"+setOne {
			return p.Reason, p.KeptPrevious
		}
	}

	return "", false
}

// refusals are flag files that the relay refuses. Each one is read as a first version, as a change of a good file, and
// again after the good file came back: the answer is the same every time.
func refusals() []refusal {
	const (
		prefix  = "flags src/flags/a.yaml: the object is not a valid document: decode error"
		invalid = "flags src/flags/a.yaml: the object is not valid: "
	)

	deep := "a:\n  variations: {v: " + strings.Repeat("[", 250) + strings.Repeat("]", 250) +
		"}\n  defaultRule: {variation: v}\n"
	badQuery := "a:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n  targeting:\n" +
		"    - query: 'a ==='\n      variation: v\n"

	return []refusal{
		{"a syntax error", "a: [1, 2\n", prefix + " at line 1"},
		{"a second document", goodFlagText + "---\nb: 1\n", prefix + " at line 4"},
		{"a duplicate key", goodFlagText + goodFlagText, prefix + " at line 4"},
		{
			"a key that is not a string",
			"~:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n",
			prefix + " at line 1",
		},
		{"a flag that is not a mapping", "a: 5\n", prefix + " at line 1"},
		{
			"a flag with no variations",
			"a:\n  defaultRule: {variation: v}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"a\"",
		},
		{
			"a flag with an empty name",
			"\"\":\n  variations: {v: 1}\n  defaultRule: {variation: v}\n",
			invalid + "1 problems, first problem: invalid-name, in flags \"\"",
		},
		{"a flag that the flag check refuses", badQuery, invalid + "1 flags do not pass the flag check: \"a\""},
		{
			"a flag that is one of many bad ones",
			goodFlagMore + "c:\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"c\"",
		},
		{
			"five flags with no variations name three and count the rest",
			goodFlagMore + "c:\n  variations: {}\nd:\n  variations: {}\ne:\n  variations: {}\nf:\n  variations: {}\n" +
				"g:\n  variations: {}\n",
			invalid + "10 problems, first problem: missing-value, in flags \"c\", \"d\", \"e\" and 2 more",
		},
		{
			"a flag key that is very long is cut",
			strings.Repeat("k", 100) + ":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"" + strings.Repeat("k", 79) + "…\"",
		},
		{
			"a file that is not a flag file is counted and no key is named",
			"alpha_setting:\n  user: x\nbeta_setting:\n  v: 1\ngamma_setting:\n  a: b\ndelta_setting:\n  a: b\n",
			invalid + "8 problems, first problem: missing-value",
		},
		{
			"a mixed file names the flags that have a problem and not the other entries",
			"c:\n  variations: {}\nalpha_setting:\n  user: x\nbeta_setting:\n  v: 1\nd:\n  variations: {}\n" +
				"gamma_setting:\n  a: b\n",
			invalid + "10 problems, first problem: missing-value, in flags \"c\", \"d\"",
		},
		{
			"a flag key with a newline",
			"\"a INJECT\\nlevel=ERROR\":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"a INJECT level=ERROR\"",
		},
		{
			"a flag key with an escape character",
			"\"\\e[31mRED\\e[0m\":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"[31mRED [0m\"",
		},
		{
			"a flag key with a NUL",
			"\"a\\0b\":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"a b\"",
		},
		{
			"a flag key with a quote",
			"\"a\\\" evil=1\":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"a\\\" evil=1\"",
		},
		{
			"a flag key with a bidi override",
			"\"a\\u202eb\":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"a\\u202eb\"",
		},
		{
			"a flag key of 100 multi-byte runes",
			strings.Repeat("é", 100) + ":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"" + strings.Repeat("é", 79) + "…\"",
		},
		{
			"a flag key of spaces only",
			"\"   \":\n  variations: {}\n",
			invalid + "2 problems, first problem: missing-value, in flags \"\"",
		},
		{"a too deep value", deep, prefix},
		{"json that is not valid", "{\"a\": ", prefix + " at line 1"},
		{
			"a merge key that is not a flag",
			"base: &b {variations: {v: 1}}\nc:\n  <<: *b\n  defaultRule: 7\n",
			prefix + " at line 4",
		},
	}
}

// A flag file that was refused is refused with the same words however the relay came to it: as a first version, after a
// good one, and again; and a good file after it is accepted. The answer that the relay keeps for a file never decides
// another content.
func TestConsumer_RefusalsAreTheSameWarmAndCold(t *testing.T) {
	t.Parallel()

	for _, tt := range refusals() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cold := newRig(t)
			cold.feed(setEvent(setOne, setNoName, map[string]string{fileA: tt.body}), pass(setOne))

			first, kept := reasonOf(statusOf(cold.cons))
			require.NotEmpty(t, first, "the file is refused")
			assert.Equal(t, tt.reason, first)
			assert.False(t, kept, "there is no earlier version")

			warm := newRig(t)
			warm.feed(setEvent(setOne, setNoName, map[string]string{fileA: goodFlagMore}), pass(setOne))
			require.Empty(t, warm.cons.Status().Invalid)
			good := warm.cons.Status().Generation

			for round := range 3 {
				warm.feed(setEvent(setOne, setNoName, map[string]string{fileA: tt.body}), pass(setOne))

				got, keptWarm := reasonOf(statusOf(warm.cons))
				assert.Equal(t, first, got, "round %d: the reason after a good version", round)
				assert.True(t, keptWarm, "round %d: the last good version keeps serving", round)
				assert.Equal(t, good, warm.cons.Status().Generation, "round %d: no new generation", round)
			}

			// the good bytes come back, identical to the ones of before, and are accepted
			warm.feed(setEvent(setOne, setNoName, map[string]string{fileA: goodFlagMore}), pass(setOne))
			assert.Empty(t, warm.cons.Status().Invalid)
			assert.Equal(t, 2, warm.cons.Status().Flags)

			// a changed good file, then the bad one again: refused again
			warm.feed(setEvent(setOne, setNoName, map[string]string{fileA: goodFlagText}), pass(setOne))
			assert.Empty(t, warm.cons.Status().Invalid)
			assert.Equal(t, 1, warm.cons.Status().Flags)

			warm.feed(setEvent(setOne, setNoName, map[string]string{fileA: tt.body}), pass(setOne))

			got, _ := reasonOf(statusOf(warm.cons))
			assert.Equal(t, first, got)
		})
	}
}

// A flag file whose flags are partly new and partly the text of an earlier version is accepted or refused as a whole,
// for every kind of change of one flag.
func TestConsumer_OneFlagChangesInAKnownFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		edit    string
		invalid bool
	}{
		{name: "a value", edit: "b:\n  variations: {v: 3}\n  defaultRule: {variation: v}\n"},
		{
			name: "a new flag",
			edit: "b:\n  variations: {v: 2}\n  defaultRule: {variation: v}\n" +
				"c: {variations: {v: 1}, defaultRule: {variation: v}}\n",
		},
		{name: "the same flag, bad", edit: "b:\n  variations: {}\n", invalid: true},
		{
			name: "the same flag, an unknown field",
			edit: "b:\n  variations: {v: 2}\n  defaultRule: {variation: v}\n  note: x\n",
		},
		{name: "the same flag under another name", edit: "z:\n  variations: {v: 2}\n  defaultRule: {variation: v}\n"},
		{
			name: "the flag text is the one of another flag",
			edit: "b:\n  variations: {v: 1, w: 0}\n  defaultRule: {variation: v}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: goodFlagMore}), pass(setOne))
			require.Empty(t, rig.cons.Status().Invalid)

			rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: goodFlagText + tt.edit}), pass(setOne))

			if tt.invalid {
				require.Len(t, rig.cons.Status().Invalid, 1)
				assert.True(t, rig.cons.Status().Invalid[0].KeptPrevious)

				return
			}

			assert.Empty(t, rig.cons.Status().Invalid)
			assert.Equal(t, 2+strings.Count(tt.edit, "c:"), rig.cons.Status().Flags)
		})
	}
}

// Two flag set files that name flag files of the same bytes share the answer of the validation, and nothing else: each
// has its own name and keys, and one of the files turning bad does not touch the other.
func TestConsumer_SameBytesUnderTwoFlagSets(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	one := setEvent(
		setOne,
		"name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n",
		map[string]string{fileA: goodFlagMore},
	)
	two := setEvent(
		setTwo,
		"name: two\napiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n",
		map[string]string{fileB: goodFlagMore},
	)

	rig.feed(one, two, pass(setOne, setTwo))

	status := rig.cons.Status()
	require.Empty(t, status.Invalid)
	assert.Equal(t, 2, status.FlagSets)

	contents := rig.rec.all()
	require.Len(t, contents, 1)

	// the file of the second set turns bad: only that set is refused, and the first one is as it was
	bad := setEvent(
		setTwo,
		"name: two\napiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n",
		map[string]string{fileB: "b:\n  variations: {}\n"},
	)
	rig.feed(bad, pass(setOne, setTwo))

	status = rig.cons.Status()
	require.Len(t, status.Invalid, 1)
	assert.Equal(t, connSrc+"/"+setTwo, status.Invalid[0].File)
	assert.True(t, status.Invalid[0].KeptPrevious)
	assert.Equal(t, 2, status.FlagSets)
}

// Two public flag sets that define the same flag key are refused, whatever was known of their files: the list of the
// keys of a file is the same for a file that was read now and for one that was validated before.
func TestConsumer_PublicKeyListOfAKnownFile(t *testing.T) {
	t.Parallel()

	public := func(key, name, file, body string) flagsource.Event {
		return setEvent(
			key,
			"name: "+name+"\npublic: true\nflags:\n  - {key: "+file+"}\n",
			map[string]string{file: body},
		)
	}

	rig := newRig(t)
	rig.feed(
		public(setOne, "one", fileA, goodFlagText),
		public(setTwo, "two", fileB, "c:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n"),
		pass(setOne, setTwo),
	)
	require.Empty(t, rig.cons.Status().Invalid)

	// the second file now holds the key of the first, next to its own, in a file whose flag c is known
	rig.feed(
		public(setTwo, "two", fileB, "c:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n"+goodFlagText),
		pass(setOne, setTwo),
	)
	require.Len(t, rig.cons.Status().Invalid, 1)
	assert.Contains(t, rig.cons.Status().Invalid[0].Reason, "public")

	// and the file that holds the key alone is fine again
	rig.feed(
		public(setTwo, "two", fileB, "c:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n"),
		pass(setOne, setTwo),
	)
	assert.Empty(t, rig.cons.Status().Invalid)
}

// A rewrite of a flag file with the same bytes under a new date is a change of nothing: the answer is the one before.
func TestConsumer_SameBytesNewDate(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	event := setEvent(setOne, setNoName, map[string]string{fileA: goodFlagMore})
	rig.feed(event, pass(setOne))

	again := setEvent(setOne, setNoName, map[string]string{fileA: goodFlagMore})
	again.Modified = rig.clk.Now().Add(time.Hour)

	for i := range again.Files {
		again.Files[i].Modified = again.Modified
	}

	rig.feed(again, pass(setOne))

	status := rig.cons.Status()
	assert.Empty(t, status.Invalid)
	assert.Equal(t, 2, status.Flags)
}

// Flag files that the relay accepts, in every shape that the readers take: plain, with a time, with an unknown field,
// with an anchor and alias, as JSON, and empty. Each is accepted as a first version and after another good version, and
// the number of its flags is the same.
func TestConsumer_Acceptances(t *testing.T) {
	t.Parallel()

	const (
		flagBody = "{variations: {v: 1}, defaultRule: {variation: v}"
		timed    = "scheduledRollout: [{date: 2025-06-15T12:00:00Z, variation: v}]"
	)

	tests := []struct {
		name  string
		body  string
		flags int
	}{
		{name: "two flags", body: "a: " + flagBody + "}\nb: " + flagBody + "}\n", flags: 2},
		{name: "a flag with a time", body: "a: " + flagBody + ", " + timed + "}\n", flags: 1},
		{name: "a flag with an unknown field", body: "a: " + flagBody + ", note: x}\n", flags: 1},
		{name: "an anchor and an alias", body: "a: &x " + flagBody + "}\nb: *x\n", flags: 2},
		{name: "json", body: `{"a": {"variations": {"v": 1}, "defaultRule": {"variation": "v"}}}` + "\n", flags: 1},
		{name: "an empty file", body: "", flags: 0},
		{name: "a file with a comment only", body: "# nothing\n", flags: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cold := newRig(t)
			cold.feed(setEvent(setOne, setNoName, map[string]string{fileA: tt.body}), pass(setOne))
			assert.Empty(t, cold.cons.Status().Invalid)
			assert.Equal(t, tt.flags, cold.cons.Status().Flags)

			warm := newRig(t)
			warm.feed(setEvent(setOne, setNoName, map[string]string{fileA: goodFlagMore}), pass(setOne))
			warm.feed(setEvent(setOne, setNoName, map[string]string{fileA: tt.body + "# edited\n"}), pass(setOne))
			assert.Empty(t, warm.cons.Status().Invalid)
			assert.Equal(t, tt.flags, warm.cons.Status().Flags)
		})
	}
}

func TestConsumer_DateErrorPreservesPathAndRedactsValue(t *testing.T) {
	t.Parallel()

	badSecret := testsecret.Decode("QkFELVNFQ1JFVC1EQVRF")

	tests := []struct {
		name      string
		fileKey   string
		body      string
		wantPath  string
		wantLine  string
		wantExact string
	}{
		{
			name:    "yaml unquoted scheduled rollout date",
			fileKey: fileA,
			body: "flagA:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n" +
				"  scheduledRollout:\n    - date: " + badSecret + "\n      variation: v\n",
			wantPath: "flagA.scheduledRollout[0].date",
			wantLine: "at line 5",
		},
		{
			name:    "yaml quoted experimentation start",
			fileKey: fileA,
			body: "flagB:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n" +
				"  experimentation:\n    start: \"" + badSecret + "\"\n    end: 2030-01-02T00:00:00Z\n",
			wantPath: "flagB.experimentation.start",
			wantLine: "at line 5",
		},
		{
			name:    "json scheduled rollout date",
			fileKey: treeJSONFile,
			body: `{"flagC":{"variations":{"v":1},"defaultRule":{"variation":"v"},` +
				`"scheduledRollout":[{"date":"` + badSecret + `","variation":"v"}]}}`,
			wantPath: "flagC.scheduledRollout[0].date",
		},
		{
			name:    "json mixed-case Date field",
			fileKey: treeJSONFile,
			body: `{"flagD":{"variations":{"v":1},"defaultRule":{"variation":"v"},` +
				`"scheduledRollout":[{"Date":"` + badSecret + `","variation":"v"}]}}`,
			wantPath: "scheduledRollout",
		},
		{
			name:    "flag named like timestamp expectation keeps non-date error generic",
			fileKey: treeJSONFile,
			body: `{"expected a timestamp:":{"variations":{"v":1},"defaultRule":{"variation":"v"},` +
				`"Disable":"` + badSecret + `"}}`,
			wantExact: "flags src/flags/a.json: the object is not valid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(setEvent(setOne, setNoName, map[string]string{tt.fileKey: tt.body}), pass(setOne))

			got, kept := reasonOf(statusOf(rig.cons))
			require.NotEmpty(t, got)
			assert.False(t, kept)
			assert.NotContains(t, got, badSecret)

			if tt.wantExact != "" {
				assert.Equal(t, tt.wantExact, got)

				return
			}

			assert.Contains(t, got, tt.wantPath)
			assert.Contains(t, got, "expected a timestamp:")

			if tt.wantLine != "" {
				assert.Contains(t, got, tt.wantLine)
			}
		})
	}
}
