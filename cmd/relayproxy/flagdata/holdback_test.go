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

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

const (
	kindFlagSets = "flagSets"
	keySet       = "apiKeys: [k1]\nflags:\n  - {key: flags/%s.yaml}\n"
	detailDown   = "the store is down"
)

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

func TestConsumer_Handle_UnreadableHolderIsNotReplaced(t *testing.T) {
	t.Parallel()

	const (
		fileHolder   = "sets/a.yaml"
		fileSquatter = "sets/b.yaml"
	)

	tests := []struct {
		wantInvalid   map[string]string
		name          string
		events        []flagsource.Event
		advance       time.Duration
		wantFlagSets  int
		wantContested int
		wantReady     bool
	}{
		{
			name: "a squatter does not take the API key of a file that cannot be read at the start",
			events: []flagsource.Event{
				unreadableAt(fileHolder), setWith(fileSquatter, "b"), pass(fileHolder, fileSquatter),
			},
			wantInvalid: map[string]string{fileHolder: detailDown, fileSquatter: "cannot be read yet"},
		},
		{
			name: "the holder that comes back meets the squatter: neither is served, and it is contested",
			events: []flagsource.Event{
				unreadableAt(fileHolder), setWith(fileSquatter, "b"), pass(fileHolder, fileSquatter),
				setWith(fileHolder, "a"), pass(fileHolder, fileSquatter),
			},
			wantReady: true, wantContested: 1,
			wantInvalid: map[string]string{fileHolder: reasonNoHolder, fileSquatter: reasonNoHolder},
		},
		{
			name: "a file that stays unreadable holds the others back for the grace only",
			events: []flagsource.Event{
				unreadableAt(fileHolder), setWith(fileSquatter, "b"), pass(fileHolder, fileSquatter),
			},
			advance:      grace,
			wantFlagSets: 1, wantReady: true, wantInvalid: map[string]string{fileHolder: detailDown},
		},
		{
			name: "a file that was served keeps serving while another one cannot be read",
			events: []flagsource.Event{
				setWith(fileSquatter, "b"), pass(fileSquatter),
				unreadableAt(fileHolder), pass(fileHolder, fileSquatter),
			},
			wantFlagSets: 1, wantReady: true, wantInvalid: map[string]string{fileHolder: detailDown},
		},
		{
			name: "a file whose content is invalid is no blind file: it is a problem of that file",
			events: []flagsource.Event{
				setEvent(
					fileHolder,
					"not: [a flag set",
					nil,
				),
				setWith(fileSquatter, "b"),
				pass(fileHolder, fileSquatter),
			},
			wantFlagSets: 1, wantReady: true, wantInvalid: map[string]string{fileHolder: ""},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events[:len(tt.events)]...)

			if tt.advance > 0 {
				rig.clk.Advance(tt.advance)
				rig.feed(pass(fileHolder, fileSquatter))
			}

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Equal(t, tt.wantReady, status.Ready)
			assert.Len(t, status.Contested, tt.wantContested)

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

func TestConsumer_Handle_UnreadableFileDoesNotBlockStartWithState(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	rig.feed(setWith("sets/c.yaml", "c"), pass("sets/c.yaml"))
	require.Equal(t, 1, rig.cons.Status().FlagSets)

	// an unrelated file that is served keeps serving; a new file waits only for the file that cannot be read
	rig.feed(unreadableAt("sets/a.yaml"), setWith("sets/c.yaml", "c"), pass("sets/a.yaml", "sets/c.yaml"))

	status := rig.cons.Status()
	assert.Equal(t, 1, status.FlagSets)
	assert.True(t, status.Ready)
}

func TestConsumer_Handle_PublicFlagKeyIsReserved(t *testing.T) {
	t.Parallel()

	const (
		pubFirst = "sets/a.yaml"
		pubRival = "sets/r.yaml"
	)

	tests := []struct {
		name         string
		wantInvalid  string
		events       []flagsource.Event
		wantFlagSets int
		advance      bool
	}{
		{
			name: "the second public flag set is invalid while the first one holds the key",
			events: []flagsource.Event{
				setEvent(pubFirst, "flags:\n  - {key: flags/a.yaml}\n", map[string]string{fileA: flagFile(1)}),
				pass(pubFirst),
				setEvent(pubRival, "flags:\n  - {key: flags/a.yaml}\n", map[string]string{fileA: flagFile(1)}),
				pass(pubFirst, pubRival),
			},
			wantFlagSets: 1, wantInvalid: "already used by",
		},
		{
			name: "the key of an absent public flag set is not taken by another file at once",
			events: []flagsource.Event{
				setEvent(pubFirst, "flags:\n  - {key: flags/a.yaml}\n", map[string]string{fileA: flagFile(1)}),
				pass(pubFirst),
				setEvent(pubRival, "flags:\n  - {key: flags/a.yaml}\n", map[string]string{fileA: flagFile(1)}),
				pass(pubFirst, pubRival),
				pass(pubRival),
			},
			wantFlagSets: 0, wantInvalid: "is held for",
		},
		{
			name: "the key is free after the grace",
			events: []flagsource.Event{
				setEvent(pubFirst, "flags:\n  - {key: flags/a.yaml}\n", map[string]string{fileA: flagFile(1)}),
				pass(pubFirst),
				setEvent(pubRival, "flags:\n  - {key: flags/a.yaml}\n", map[string]string{fileA: flagFile(1)}),
				pass(pubFirst, pubRival),
				pass(pubRival),
			},
			advance: true, wantFlagSets: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events...)

			if tt.advance {
				rig.clk.Advance(grace + time.Second)
				rig.feed(pass(pubRival))
			}

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)

			if tt.wantInvalid != "" {
				require.NotEmpty(t, status.Invalid)
				assert.Contains(t, status.Invalid[len(status.Invalid)-1].Reason, tt.wantInvalid)
			}
		})
	}
}

func TestConsumer_Handle_ContestedClaimIsLoud(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	rig := newRig(t)
	rig.cons = flagdata.New(&flagdata.Config{
		Applier: rig.rec, Now: rig.clk.Now, ClaimGrace: grace,
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo})),
	})

	fileOne, fileTwo := "sets/a.yaml", "sets/b.yaml"
	events := []flagsource.Event{setWith(fileOne, "a"), setWith(fileTwo, "b"), pass(fileOne, fileTwo)}

	rig.feed(events...)
	rig.feed(pass(fileOne, fileTwo))

	errorLines := func() int { return strings.Count(logs.String(), `"level":"ERROR"`) }

	assert.Equal(t, 1, errorLines(), "once per distinct conflict")
	assert.NotContains(t, logs.String(), "k1", "the API key is never logged")
	assert.Contains(t, logs.String(), "sets/a.yaml")
	assert.Contains(t, logs.String(), "sets/b.yaml")

	rig.clk.Advance(6 * time.Minute)
	rig.feed(pass(fileOne, fileTwo))
	assert.Equal(t, 2, errorLines(), "repeated every few minutes while it lasts")

	status := rig.cons.Status()
	require.Len(t, status.Contested, 1)
	assert.Equal(t, []string{connSrc + "/" + fileOne, connSrc + "/" + fileTwo}, status.Contested[0].Files)
	assert.True(t, status.Ready)

	// one file drops the claim: the conflict ends, and so does the gauge source
	rig.feed(
		setEvent(fileTwo, "apiKeys: [k2]\nflags:\n  - {key: flags/b.yaml}\n", map[string]string{fileB: flagFile(1)}),
		pass(fileOne, fileTwo),
	)
	assert.Empty(t, rig.cons.Status().Contested)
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

	t.Run("a start with a source down is not ready, and is ready when the source is back", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.feed(setIn(bucketA, "sets/a.yaml", "ka", 1), passOf(down, setA))

		status := rig.cons.Status()
		assert.False(t, status.Ready)
		assert.Empty(t, rig.rec.all())
		require.Len(t, status.Incomplete, 1)
		assert.Equal(t, "unavailable", status.Incomplete[0].Reason)

		rig.feed(setIn(bucketB, "sets/b.yaml", "kb", 1), passOf(nil, setA, setB))
		status = rig.cons.Status()
		assert.True(t, status.Ready)
		assert.Equal(t, 2, status.FlagSets)
		assert.Empty(t, status.Incomplete)
	})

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
		rig.clk.Advance(grace * 3)

		// B is down for longer than the grace; a file of A that claims the key of B gets nothing
		rig.feed(setIn(bucketA, "sets/a.yaml", "kb", 1), passOf(down, setA))

		status := rig.cons.Status()
		assert.Equal(t, 1, status.FlagSets)
		require.Len(t, status.Invalid, 1)
		assert.Contains(t, status.Invalid[0].Reason, "already used by")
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
				Applier: rig.rec, Now: rig.clk.Now, ClaimGrace: grace,
				Logger: slog.New(slog.NewTextHandler(&logs, nil)),
			})

			event := unreadableAt(tt.key)
			event.Detail = "x"
			rig.feed(event, setWith("sets/b.yaml", "b"), pass(tt.key, "sets/b.yaml"))
			rig.clk.Advance(grace)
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

var _ = context.Background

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
