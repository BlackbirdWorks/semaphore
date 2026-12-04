package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	connDef  = "defs"
	connFlag = "flags"
)

// splitEvent is a flag set file on connDef whose flag file is on connFlag.
func splitEvent() flagsource.Event {
	event := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
	event.Set = flagsource.Ref{Connection: connDef, Key: setOne}

	for i := range event.Files {
		event.Files[i].Ref.Connection = connFlag
	}

	return event
}

// passOf is a completed pass that lists the given flag set files and cannot list the given connections.
func passOf(present []flagsource.Ref, down ...string) flagsource.Event {
	event := flagsource.Event{Kind: flagsource.KindPass, Present: present}

	for _, conn := range down {
		event.Incomplete = append(event.Incomplete, flagsource.Incomplete{
			Scope: flagsource.Scope{Connection: conn}, Reason: flagsource.ReasonUnavailable, Detail: textDown,
		})
	}

	return event
}

// oldRecord is the cache record of an older run: the flag set document had the virtual connection.
func oldRecord(t *testing.T, restored *flagdata.Restored) *flagdata.Restored {
	t.Helper()

	doc, _, err := flagspec.Unmarshal(restored.Document)
	require.NoError(t, err)

	for i := range doc.Objects {
		if doc.Objects[i].Kind == flagspec.KindFlagSets {
			doc.Objects[i].Connection = flagdata.VirtualConnection
		}
	}

	body, err := flagspec.Marshal(doc)
	require.NoError(t, err)

	return &flagdata.Restored{ETag: restored.ETag, Document: body, Objects: restored.Objects}
}

// A restored flag set stays served while the place of its flag set file cannot be read, whatever the place of its flag
// files does; it goes when a successful listing shows the file is deleted.
func TestConsumer_Seed_DefinitionOnOtherConnection(t *testing.T) {
	t.Parallel()

	event := splitEvent()
	present := []flagsource.Ref{event.Set}

	gen := generationOf(t, event, passOf(present))
	fresh := restoredOf(gen)

	tests := []struct {
		restored       *flagdata.Restored
		name           string
		pass           flagsource.Event
		wantFlagSets   int
		wantIncomplete int
	}{
		{
			name: "definition place down, flag place up: stays", restored: fresh,
			pass: passOf(nil, connDef), wantFlagSets: 1, wantIncomplete: 1,
		},
		{
			name: "definition place up and the file deleted: gone at once", restored: fresh,
			pass: passOf(nil, connFlag), wantFlagSets: 0, wantIncomplete: 1,
		},
		{
			name: "both places down: stays", restored: fresh,
			pass: passOf(nil, connDef, connFlag), wantFlagSets: 1, wantIncomplete: 2,
		},
		{
			name: "every place up and the file deleted: gone", restored: fresh,
			pass: passOf(nil), wantFlagSets: 0, wantIncomplete: 0,
		},
		{
			name: "an older record: the flag file place decides, down: stays", restored: oldRecord(t, fresh),
			pass: passOf(nil, connFlag), wantFlagSets: 1, wantIncomplete: 1,
		},
		{
			name: "an older record: the flag file place up and the other down: gone", restored: oldRecord(t, fresh),
			pass: passOf(nil, connDef), wantFlagSets: 0, wantIncomplete: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.cons.Seed(tt.restored)
			require.Equal(t, 1, rig.cons.Status().Unconfirmed, "the restored record loads")

			rig.feed(tt.pass)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Len(t, status.Incomplete, tt.wantIncomplete, "the problem is shown in the status")
			assert.Empty(t, status.Invalid)
		})
	}
}
