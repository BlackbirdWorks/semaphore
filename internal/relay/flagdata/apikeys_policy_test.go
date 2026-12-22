package flagdata_test

import (
	"encoding/json/v2"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	msgPublicSet   = "flag data: flag set is served without an API key (public)"
	canaryKeyVal   = "canary-client-val"
	reasonNullKey  = "apiKeys must not contain a null entry"
	reasonEmptyKey = "apiKeys must not contain an empty key"
	reasonNoAPIKey = "flag set has no API keys"
)

type logRecord struct {
	Level   string `json:"level"`
	Msg     string `json:"msg"`
	File    string `json:"file"`
	FlagSet string `json:"flagSet"`
	Reason  string `json:"reason"`
}

func parseRecords(t *testing.T, logs *logRecords, msg string) []logRecord {
	t.Helper()

	lines := logs.lines(msg)
	out := make([]logRecord, 0, len(lines))

	for _, line := range lines {
		var rec logRecord
		require.NoError(t, json.Unmarshal([]byte(line), &rec, jsonkit.Lenient()))
		out = append(out, rec)
	}

	return out
}

func TestConsumer_InvalidAPIKeysAndExplicitPublic(t *testing.T) {
	t.Parallel()

	filesA := map[string]string{fileA: flagFile(1)}

	tests := []struct {
		name       string
		body       string
		wantReason string
		unreadable bool
	}{
		{
			name:       "tilde null entry",
			body:       "name: bad\napiKeys: [~]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNullKey,
		},
		{
			name:       "bare dash null entry",
			body:       "name: bad\napiKeys:\n  -\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNullKey,
		},
		{
			name:       "literal null entry",
			body:       "name: bad\napiKeys: [null]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNullKey,
		},
		{
			name:       "mixed valid and null entry",
			body:       "name: bad\napiKeys: [" + canaryKeyVal + ", ~]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNullKey,
		},
		{
			name:       "empty string entry",
			body:       "name: bad\napiKeys: [\"\"]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonEmptyKey,
		},
		{
			name:       "mixed valid and empty string entry",
			body:       "name: bad\napiKeys: [" + canaryKeyVal + ", \"\"]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonEmptyKey,
		},
		{
			name:       "whitespace only entry",
			body:       "name: bad\napiKeys: [\"   \"]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonEmptyKey,
		},
		{
			name:       "absent apiKeys without public",
			body:       "name: bad\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNoAPIKey,
		},
		{
			name:       "null apiKeys without public",
			body:       "name: bad\napiKeys: null\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNoAPIKey,
		},
		{
			name:       "empty apiKeys list without public",
			body:       "name: bad\napiKeys: []\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNoAPIKey,
		},
		{
			name:       "public true combined with apiKeys",
			body:       "name: bad\npublic: true\napiKeys: [" + canaryKeyVal + "]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: "public: true cannot be combined with apiKeys",
		},
		{
			name:       "unreadable flag file combined with missing apiKeys",
			body:       "name: bad\nflags:\n  - {key: flags/missing.yaml}\n",
			unreadable: true,
			wantReason: reasonNoAPIKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)

			var event flagsource.Event
			if tt.unreadable {
				event = flagsource.Event{
					Kind:   flagsource.KindUnreadable,
					Set:    ref(setOne),
					Reason: flagsource.ReasonNotFound,
					Detail: "flags flags/missing.yaml: not found",
					Bytes:  []byte(tt.body),
				}
			} else {
				event = setEvent(setOne, tt.body, filesA)
			}

			rig.feed(event, pass(setOne))

			status := rig.cons.Status()
			assert.Equal(t, 0, status.FlagSets)
			assert.Equal(t, 1, status.InvalidCount)
			require.Len(t, status.Invalid, 1)
			assert.Equal(t, connSrc+"/"+setOne, status.Invalid[0].File)
			assert.Equal(t, flagdata.ProblemInvalidKeys, status.Invalid[0].Kind)
			assert.Contains(t, status.Invalid[0].Reason, tt.wantReason)
			assert.NotContains(t, status.Invalid[0].Reason, canaryKeyVal)
			assert.False(t, status.Invalid[0].KeptPrevious)
			assert.Empty(t, logs.lines(msgPublicSet), "refused set must never be served public")

			errRecords := parseRecords(t, logs, msgNotUsable)
			require.Len(t, errRecords, 1, "must log immediately on pass 1")
			assert.Equal(t, "ERROR", errRecords[0].Level)
			assert.Equal(t, connSrc+"/"+setOne, errRecords[0].File)
			assert.Contains(t, errRecords[0].Reason, tt.wantReason)
			assert.NotContains(t, errRecords[0].Reason, canaryKeyVal)

			// An unchanged second pass must not duplicate the error record.
			rig.feed(event, pass(setOne))
			assert.Len(t, logs.lines(msgNotUsable), 1)

			// Fixing the file clears the invalid state and logs msgSetValid.
			good := setEvent(setOne, "name: good\napiKeys: [fixed-key]\nflags:\n  - {key: flags/a.yaml}\n", filesA)
			rig.feed(good, pass(setOne))

			fixed := rig.cons.Status()
			assert.Equal(t, 1, fixed.FlagSets)
			assert.Equal(t, 0, fixed.InvalidCount)
			assert.Empty(t, fixed.Invalid)
			assert.Len(t, logs.lines(msgSetValid), 1)
		})
	}
}

func TestConsumer_InvalidAPIKeys_DropsLastGoodVersion(t *testing.T) {
	t.Parallel()

	filesA := map[string]string{fileA: flagFile(1)}
	valid := "name: alpha\napiKeys: [alpha-key]\nflags:\n  - {key: flags/a.yaml}\n"
	validPublic := "name: alpha\npublic: true\nflags:\n  - {key: flags/a.yaml}\n"

	tests := []struct {
		name       string
		initial    string
		broken     string
		wantReason string
	}{
		{
			name:       "edited to empty string key",
			initial:    valid,
			broken:     "name: alpha\napiKeys: [\"\"]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonEmptyKey,
		},
		{
			name:       "edited to null entry",
			initial:    valid,
			broken:     "name: alpha\napiKeys: [~]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNullKey,
		},
		{
			name:       "edited to remove apiKeys without public",
			initial:    valid,
			broken:     "name: alpha\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonNoAPIKey,
		},
		{
			name:       "edited to wrong type apiKeys",
			initial:    valid,
			broken:     "name: alpha\napiKeys: 3\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: "wrong type",
		},
		{
			name:       "edited to wrong type public",
			initial:    valid,
			broken:     "name: alpha\npublic: \"yes\"\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: "wrong type",
		},
		{
			name:       "edited to public true combined with apiKeys",
			initial:    valid,
			broken:     "name: alpha\npublic: true\napiKeys: [alpha-key]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: "public: true cannot be combined with apiKeys",
		},
		{
			name:       "previously public set edited to empty string key",
			initial:    validPublic,
			broken:     "name: alpha\napiKeys: [\"\"]\nflags:\n  - {key: flags/a.yaml}\n",
			wantReason: reasonEmptyKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)
			rig.feed(setEvent(setOne, tt.initial, filesA), pass(setOne))
			require.Equal(t, 1, rig.cons.Status().FlagSets)

			rig.feed(setEvent(setOne, tt.broken, filesA), pass(setOne))

			status := rig.cons.Status()
			assert.Equal(t, 0, status.FlagSets, "invalid keys must drop last good version")
			assert.Equal(t, 1, status.InvalidCount)
			require.Len(t, status.Invalid, 1)
			assert.False(t, status.Invalid[0].KeptPrevious)
			assert.Equal(t, flagdata.ProblemInvalidKeys, status.Invalid[0].Kind)
			assert.Contains(t, status.Invalid[0].Reason, tt.wantReason)

			errRecords := parseRecords(t, logs, msgNotUsable)
			require.Len(t, errRecords, 1)
			assert.Equal(t, "ERROR", errRecords[0].Level)

			// A later transient unreadable event with no bytes must not resurrect the dropped keys or public access.
			rig.feed(flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setOne),
				Reason: flagsource.ReasonUnavailable,
				Detail: textDown,
			}, pass(setOne))
			assert.Equal(t, 0, rig.cons.Status().FlagSets)
		})
	}
}

func TestConsumer_InvalidCountIsUncapped(t *testing.T) {
	t.Parallel()

	const total = 25

	rig, _ := newLoggedRig(t)
	keys := make([]string, 0, total)
	events := make([]flagsource.Event, 0, total+1)

	for i := range total {
		key := fmt.Sprintf("sets/bad-%02d.yaml", i)
		keys = append(keys, key)
		events = append(events, setEvent(key, "apiKeys: [\"\"]\nflags:\n  - {key: flags/a.yaml}\n", nil))
	}

	events = append(events, pass(keys...))
	rig.feed(events...)

	status := rig.cons.Status()
	assert.Len(t, status.Invalid, 20)
	assert.Equal(t, total, status.InvalidCount)
}

func TestConsumer_PublicFlagSetLogsWarning(t *testing.T) {
	t.Parallel()

	filesA := map[string]string{fileA: flagFile(1)}
	filesB := map[string]string{fileA: flagFile(2)}

	t.Run("explicit public set file warns at start and reload only", func(t *testing.T) {
		t.Parallel()

		rig, logs := newLoggedRig(t)
		body := "name: open\npublic: true\nflags:\n  - {key: flags/a.yaml}\n"

		rig.feed(setEvent(setOne, body, filesA), pass(setOne))
		assert.Equal(t, 1, rig.cons.Status().FlagSets)

		recs := parseRecords(t, logs, msgPublicSet)
		require.Len(t, recs, 1)
		assert.Equal(t, "WARN", recs[0].Level)
		assert.Equal(t, connSrc+"/"+setOne, recs[0].File)
		assert.Equal(t, "open", recs[0].FlagSet)

		// Unchanged poll must not repeat the warning.
		rig.feed(setEvent(setOne, body, filesA), pass(setOne))
		assert.Len(t, logs.lines(msgPublicSet), 1)

		// Reload that changes the generation warns again.
		rig.feed(setEvent(setOne, body, filesB), pass(setOne))
		assert.Len(t, logs.lines(msgPublicSet), 2)
	})

	t.Run("bootstrap default set stays public without apiKeys and warns", func(t *testing.T) {
		t.Parallel()

		rig, logs := newLoggedRig(t)
		rig.feed(bootstrapSet(""), passWithBootstrap())
		assert.Equal(t, 1, rig.cons.Status().FlagSets)
		assert.Empty(t, rig.cons.Status().Invalid)

		recs := parseRecords(t, logs, msgPublicSet)
		require.Len(t, recs, 1)
		assert.Equal(t, "WARN", recs[0].Level)
		assert.Equal(t, flagsource.BootstrapRef().String(), recs[0].File)
		assert.Equal(t, flagsource.DefaultFlagSetName, recs[0].FlagSet)
	})

	t.Run("warns once on first live pass after Seed even when bytes are unchanged", func(t *testing.T) {
		t.Parallel()

		body := "name: open\npublic: true\nflags:\n  - {key: flags/a.yaml}\n"
		restored := restoredOf(generationOf(t, setEvent(setOne, body, filesA), pass(setOne)))

		seededRig, logs := newLoggedRig(t)
		seededRig.cons.Seed(restored)
		require.Empty(t, logs.lines(msgPublicSet))

		seededRig.feed(setEvent(setOne, body, filesA), pass(setOne))

		recs := parseRecords(t, logs, msgPublicSet)
		require.Len(t, recs, 1)
		assert.Equal(t, "WARN", recs[0].Level)
		assert.Equal(t, "open", recs[0].FlagSet)

		// Subsequent unchanged poll stays silent.
		seededRig.feed(setEvent(setOne, body, filesA), pass(setOne))
		assert.Len(t, logs.lines(msgPublicSet), 1)
	})
}
