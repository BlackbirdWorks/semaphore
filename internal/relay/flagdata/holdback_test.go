package flagdata_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	kindFlagSets = "flagSets"
	keySet       = "apiKeys: [k1]\nflags:\n  - {key: flags/%s.yaml}\n"
	detailDown   = "the store is down"
	detailGone   = "gone"
	reasonUsed   = "is claimed by"
)

var _ = context.Background

func unreadableAt(key string) flagsource.Event {
	return flagsource.Event{
		Kind: flagsource.KindUnreadable, Set: ref(key), Reason: flagsource.ReasonUnavailable, Detail: detailDown,
	}
}

func setWith(key, flagKey string) flagsource.Event {
	return setEvent(
		key,
		strings.Replace(keySet, "%s", flagKey, 1),
		map[string]string{"flags/" + flagKey + ".yaml": flagFile(1)},
	)
}

// claimedUnreadable is the event of a flag set file whose own bytes were read and whose flag file is the problem.
func claimedUnreadable() flagsource.Event {
	return flagsource.Event{
		Kind:   flagsource.KindUnreadable,
		Set:    ref("sets/a.yaml"),
		Reason: flagsource.ReasonNotFound,
		Detail: "flag file: not-found",
		Bytes:  []byte(strings.Replace(keySet, "%s", "a", 1)),
	}
}

func unreadableWith(key string, reason flagsource.Reason) flagsource.Event {
	return flagsource.Event{Kind: flagsource.KindUnreadable, Set: ref(key), Reason: reason, Detail: string(reason)}
}

func TestConsumer_Handle_UnreadableHolderIsNotReplaced(t *testing.T) {
	t.Parallel()

	const (
		fileHolder   = "sets/a.yaml"
		fileSquatter = "sets/b.yaml"
	)

	rig := newRig(t)

	// A was read, its flag file is missing: it holds its API key, and the relay is ready
	rig.feed(claimedUnreadable(), pass(fileHolder))
	status := rig.cons.Status()
	require.True(t, status.Ready)
	assert.Equal(t, 0, status.FlagSets)
	assert.False(t, invalid(t, &status, fileHolder).KeptPrevious)

	// B claims the same API key: B is the invalid one
	rig.feed(setWith(fileSquatter, "b"), pass(fileHolder, fileSquatter))
	status = rig.cons.Status()
	assert.Equal(t, 0, status.FlagSets)
	assert.Contains(t, invalid(t, &status, fileSquatter).Reason, "is claimed by src/"+fileHolder)

	// days pass: nothing changes
	rig.clk.Advance(72 * time.Hour)
	rig.feed(claimedUnreadable(), pass(fileHolder, fileSquatter))
	status = rig.cons.Status()
	assert.Equal(t, 0, status.FlagSets)
	assert.Contains(t, invalid(t, &status, fileSquatter).Reason, reasonUsed)

	// A's flag file appears: A serves, B stays invalid
	rig.feed(setWith(fileHolder, "a"), pass(fileHolder, fileSquatter))
	status = rig.cons.Status()
	assert.Equal(t, 1, status.FlagSets)
	assert.Contains(t, invalid(t, &status, fileSquatter).Reason, "is claimed by src/"+fileHolder)
}

func TestConsumer_Handle_ClaimsOfAFileWithNothingToServe(t *testing.T) {
	t.Parallel()

	const (
		fileHolder = "sets/a.yaml"
		fileOther  = "sets/b.yaml"
	)

	tests := []struct {
		name         string
		wantInvalid  map[string]string
		events       []flagsource.Event
		wantFlagSets int
		wantReady    bool
	}{
		{
			name: "both claim the same key in the first pass: the smaller key wins, and it has nothing to serve",
			events: []flagsource.Event{
				claimedUnreadable(), setWith(fileOther, "b"),
				pass(fileHolder, fileOther),
			},
			wantReady: true, wantInvalid: map[string]string{fileHolder: "", fileOther: reasonUsed},
		},
		{
			name: "a file that is refused claims nothing: the other takes the key at once",
			events: []flagsource.Event{
				unreadableWith(
					fileHolder,
					flagsource.ReasonRefused,
				),
				setWith(fileOther, "b"),
				pass(fileHolder, fileOther),
			},
			wantFlagSets: 1, wantReady: true, wantInvalid: map[string]string{fileHolder: "refused"},
		},
		{
			name: "a file that is gone from the store claims nothing",
			events: []flagsource.Event{
				unreadableWith(
					fileHolder,
					flagsource.ReasonNotFound,
				),
				setWith(fileOther, "b"),
				pass(fileHolder, fileOther),
			},
			wantFlagSets: 1, wantReady: true, wantInvalid: map[string]string{fileHolder: "not-found"},
		},
		{
			name: "a flag file that is invalid does not take the claims away",
			events: []flagsource.Event{
				setEvent(
					fileHolder,
					strings.Replace(keySet, "%s", "a", 1),
					map[string]string{fileA: "not: [a flag"},
				),
				pass(fileHolder),
				setWith(fileOther, "b"),
				pass(fileHolder, fileOther),
			},
			wantReady: true, wantInvalid: map[string]string{fileHolder: "", fileOther: reasonUsed},
		},
		{
			name: "a public flag set with flag files that cannot be read holds its name",
			events: []flagsource.Event{
				{
					Kind:   flagsource.KindUnreadable,
					Set:    ref(fileHolder),
					Reason: flagsource.ReasonNotFound,
					Detail: detailGone,
					Bytes:  []byte("name: shared\npublic: true\nflags:\n  - {key: flags/p.yaml}\n"),
				},
				pass(fileHolder),
				setEvent(fileOther, "name: shared\napiKeys: [k9]\nflags:\n  - {key: flags/b.yaml}\n",
					map[string]string{fileB: flagFile(1)}),
				pass(fileHolder, fileOther),
			},
			wantReady: true, wantInvalid: map[string]string{fileHolder: detailGone, fileOther: reasonUsed},
		},
		{
			name: "one file with a missing flag file does not delay or block the others: ready after the first pass",
			events: []flagsource.Event{
				claimedUnreadable(),
				setEvent("sets/c.yaml", "apiKeys: [k3]\nflags:\n  - {key: flags/c.yaml}\n",
					map[string]string{"flags/c.yaml": flagFile(3)}),
				pass(fileHolder, "sets/c.yaml"),
			},
			wantFlagSets: 1, wantReady: true, wantInvalid: map[string]string{fileHolder: "not-found"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Equal(t, tt.wantReady, status.Ready)

			got := map[string]string{}

			for _, p := range status.Invalid {
				got[strings.TrimPrefix(p.File, connSrc+"/")] = p.Reason
			}

			assert.Len(t, got, len(tt.wantInvalid))

			for key, want := range tt.wantInvalid {
				assert.Contains(t, got[key], want, key)
			}
		})
	}
}

func TestConsumer_Handle_FirstReadThatFailsLeavesTheSourceIncomplete(t *testing.T) {
	t.Parallel()

	const fileHolder, fileSquatter = "sets/a.yaml", "sets/b.yaml"

	rig := newRig(t)
	scope := flagsource.Scope{Connection: connSrc}
	incomplete := flagsource.Event{
		Kind: flagsource.KindPass, Present: []flagsource.Ref{ref(fileSquatter)},
		Incomplete: []flagsource.Incomplete{{Scope: scope, Reason: flagsource.ReasonUnavailable, Detail: detailDown}},
	}

	// A could not be read, and nothing is known of its claims: B is served at once (every flag set is served as soon as
	// its own source has loaded), and the failed place is a problem; the failure is a report, so the relay is ready
	rig.feed(setWith(fileSquatter, "b"), incomplete)

	status := rig.cons.Status()
	assert.True(t, status.Ready)
	assert.Equal(t, 1, status.FlagSets)
	assert.Len(t, status.Incomplete, 1)

	// the next pass reads both: both claim the key, and A comes first by its object key
	rig.feed(claimedUnreadable(), pass(fileHolder, fileSquatter))
	status = rig.cons.Status()
	assert.True(t, status.Ready)
	assert.Equal(t, 0, status.FlagSets)
	assert.Contains(t, invalid(t, &status, fileSquatter).Reason, reasonUsed)
}

func TestConsumer_Handle_UnreadableFileDoesNotBlockStartWithState(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	rig.feed(setWith("sets/c.yaml", "c"), pass("sets/c.yaml"))
	require.Equal(t, 1, rig.cons.Status().FlagSets)

	rig.feed(unreadableAt("sets/a.yaml"), setWith("sets/c.yaml", "c"), pass("sets/a.yaml", "sets/c.yaml"))

	status := rig.cons.Status()
	assert.Equal(t, 1, status.FlagSets)
	assert.True(t, status.Ready)
}

func TestConsumer_Handle_PublicFlagKeyGoesByOrder(t *testing.T) {
	t.Parallel()

	const (
		pubFirst = "sets/a.yaml"
		pubRival = "sets/r.yaml"
	)

	first := setEvent(
		pubFirst,
		"public: true\nflags:\n  - {key: flags/a.yaml}\n",
		map[string]string{fileA: flagFile(1)},
	)
	rival := setEvent(
		pubRival,
		"public: true\nflags:\n  - {key: flags/a.yaml}\n",
		map[string]string{fileA: flagFile(1)},
	)

	tests := []struct {
		name         string
		wantInvalid  string
		events       []flagsource.Event
		wantFlagSets int
	}{
		{
			name:         "the second public flag set is invalid while the first one claims the key",
			events:       []flagsource.Event{first, pass(pubFirst), rival, pass(pubFirst, pubRival)},
			wantFlagSets: 1, wantInvalid: reasonUsed,
		},
		{
			name: "the key of a public flag set that is gone goes to the other file at once",
			events: []flagsource.Event{
				first,
				pass(pubFirst),
				rival,
				pass(pubFirst, pubRival),
				gone(pubFirst),
				pass(pubRival),
			},
			wantFlagSets: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)

			if tt.wantInvalid != "" {
				require.NotEmpty(t, status.Invalid)
				assert.Contains(t, status.Invalid[len(status.Invalid)-1].Reason, tt.wantInvalid)
			}
		})
	}
}

func TestConsumer_Handle_LostClaimIsLoud(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	rig := newRig(t)
	rig.cons = flagdata.New(&flagdata.Config{
		Applier: rig.rec, Now: rig.clk.Now,
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo})),
	})

	fileOne, fileTwo := "sets/a.yaml", "sets/b.yaml"

	rig.feed(setWith(fileOne, "a"), setWith(fileTwo, "b"), pass(fileOne, fileTwo))

	assert.Equal(t, 1, strings.Count(logs.String(), `"level":"ERROR"`), "one line for the file that lost the key")
	assert.NotContains(t, logs.String(), "k1", "the API key is never logged")
	assert.Contains(t, logs.String(), "src/sets/a.yaml", "the file that has the key is named")
	assert.Contains(t, logs.String(), "src/sets/b.yaml", "and the one that lost it")

	status := rig.cons.Status()
	assert.True(t, status.Ready)
	assert.Equal(t, 1, status.FlagSets)

	// the same state again says nothing more
	rig.feed(pass(fileOne, fileTwo))
	assert.Equal(t, 1, strings.Count(logs.String(), `"level":"ERROR"`))

	// the file that lost drops the claim: it serves, and nothing is invalid
	rig.feed(
		setEvent(fileTwo, "apiKeys: [k2]\nflags:\n  - {key: flags/b.yaml}\n", map[string]string{fileB: flagFile(1)}),
		pass(fileOne, fileTwo),
	)
	assert.Equal(t, 2, rig.cons.Status().FlagSets)
	assert.Empty(t, rig.cons.Status().Invalid)
}

func TestConsumer_Handle_IncompleteSources(t *testing.T) {
	t.Parallel()

	const (
		bucketA = "a-bucket"
		bucketB = "b-bucket"
	)

	refIn := func(conn, key string) flagsource.Ref { return flagsource.Ref{Connection: conn, Key: key} }
	setIn := func(conn, key, apiKey string, flagValue int) flagsource.Event {
		body := "apiKeys: [" + apiKey + "]\nflags:\n  - {key: flags/f.yaml}\n"
		event := setEvent(key, body, map[string]string{"flags/f.yaml": flagFile(flagValue)})
		event.Set = refIn(conn, key)
		event.Files[0].Ref = refIn(conn, "flags/f.yaml")

		return event
	}
	passOf := func(incomplete []flagsource.Incomplete, present ...flagsource.Ref) flagsource.Event {
		return flagsource.Event{Kind: flagsource.KindPass, Present: present, Incomplete: incomplete}
	}
	down := []flagsource.Incomplete{{
		Scope: flagsource.Scope{Connection: bucketB}, Reason: flagsource.ReasonUnavailable, Detail: detailDown,
	}}
	setA, setB := refIn(bucketA, "sets/a.yaml"), refIn(bucketB, "sets/b.yaml")

	t.Run(
		"a start with a source down serves the others, and serves it too when the source is back",
		func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(setIn(bucketA, "sets/a.yaml", "ka", 1), passOf(down, setA))

			status := rig.cons.Status()
			assert.True(t, status.Ready, "the source that is down has reported its failure")
			assert.Equal(t, 1, status.FlagSets, "the flag set of A is served while B is down")
			require.Len(t, status.Incomplete, 1)
			assert.Equal(t, "unavailable", status.Incomplete[0].Reason)

			rig.feed(setIn(bucketB, "sets/b.yaml", "kb", 1), passOf(nil, setA, setB))
			status = rig.cons.Status()
			assert.True(t, status.Ready)
			assert.Equal(t, 2, status.FlagSets)
			assert.Empty(t, status.Incomplete)
		},
	)

	t.Run("a source that is down keeps its flag sets while the others change", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.feed(
			setIn(bucketA, "sets/a.yaml", "ka", 1),
			setIn(bucketB, "sets/b.yaml", "kb", 1),
			passOf(nil, setA, setB),
		)
		require.Equal(t, uint64(1), rig.cons.Status().Generation)

		// three passes with the bucket B down and the bucket A changing
		for i := range 3 {
			rig.feed(setIn(bucketA, "sets/a.yaml", "ka", 10+i), passOf(down, setA))

			status := rig.cons.Status()
			assert.Equal(t, uint64(2+i), status.Generation, "the generation moves for the content of A only")
			assert.Equal(t, 2, status.FlagSets, "the flag set of B is neither gone nor released")
			assert.Empty(t, status.Invalid)
			assert.Len(t, status.Incomplete, 1)
		}

		// B comes back with a change
		rig.feed(setIn(bucketB, "sets/b.yaml", "kb", 5), passOf(nil, setA, setB))

		status := rig.cons.Status()
		assert.Equal(t, uint64(5), status.Generation)
		assert.Empty(t, status.Incomplete)

		// B is gone for real: it is not in a complete pass
		rig.feed(passOf(nil, setA))
		assert.Equal(t, 1, rig.cons.Status().FlagSets)
	})

	t.Run("the claims of a source that is down are not released", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.feed(setIn(bucketB, "sets/b.yaml", "kb", 1), passOf(nil, setB))
		rig.clk.Advance(time.Hour)

		// B is down for longer than the grace; a file of A that claims the key of B gets nothing
		rig.feed(setIn(bucketA, "sets/a.yaml", "kb", 1), passOf(down, setA))

		status := rig.cons.Status()
		assert.Equal(t, 1, status.FlagSets)
		require.Len(t, status.Invalid, 1)
		assert.Contains(t, status.Invalid[0].Reason, reasonUsed)
	})
}

func TestConsumer_Handle_HostileTextIsBounded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
	}{
		{name: "a newline", key: "sets/a\nERROR forged.yaml"},
		{name: "a NUL byte and an escape", key: "sets/a\x00\x1b[31m.yaml"},
		{name: "a very long key", key: "sets/" + strings.Repeat("x", 900) + ".yaml"},
		{name: "a right to left mark", key: "sets/a\u202e.yaml"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			rig := newRig(t)
			rig.cons = flagdata.New(&flagdata.Config{
				Applier: rig.rec, Now: rig.clk.Now,
				Logger: slog.New(slog.NewTextHandler(&logs, nil)),
			})

			event := unreadableAt(tt.key)
			event.Detail = "x"
			rig.feed(event, setWith("sets/b.yaml", "b"), pass(tt.key, "sets/b.yaml"))
			rig.clk.Advance(time.Hour)
			rig.feed(setEvent(tt.key, "not: [a flag set", nil), pass(tt.key, "sets/b.yaml"))

			for _, p := range rig.cons.Status().Invalid {
				assert.NotContains(t, p.File, "\n")
				assert.NotContains(t, p.File, "\x00")
				assert.NotContains(t, p.File, "\x1b")
				assert.LessOrEqual(t, len(p.File), 260)
				assert.NotContains(t, p.Reason, "\n")
			}

			for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
				assert.NotContains(t, line, "\x1b")
				assert.LessOrEqual(t, len(line), 2000)
			}
		})
	}
}

func TestConsumer_Handle_ContentIsTheSameOnEveryReplica(t *testing.T) {
	t.Parallel()

	stamp := time.Date(2025, 5, 1, 8, 0, 0, 0, time.UTC)
	events := func() []flagsource.Event {
		set := setWith("sets/a.yaml", "a")
		set.Modified = stamp.Add(time.Hour)
		set.Files[0].Modified = stamp

		return []flagsource.Event{set, pass("sets/a.yaml")}
	}

	// two replicas that read the same store at different times
	first, second := newRig(t), newRig(t)
	second.clk.Advance(37 * time.Hour)

	first.feed(events()...)
	second.feed(events()...)

	one, two := first.rec.all(), second.rec.all()
	require.Len(t, one, 1)
	require.Len(t, two, 1)

	assert.Equal(t, one[0].Objects, two[0].Objects, "every object, with its modification time")
	assert.Equal(t, one[0].Generation, two[0].Generation)
	assert.True(t, one[0].CreatedAt.IsZero(), "no clock of this process is in the content")
	assert.True(t, two[0].CreatedAt.IsZero())

	var latest time.Time

	for _, object := range one[0].Objects {
		if object.Kind == kindFlagSets {
			latest = object.Modified
		}
	}

	assert.Equal(t, stamp.Add(time.Hour), latest, "the document of the flag set carries the newest time")
	assert.Equal(t, first.cons.Status().ContentChecksum, second.cons.Status().ContentChecksum)
}
