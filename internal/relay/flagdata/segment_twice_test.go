package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// A segments file that defines a name twice is not refused: the relay loads the first definition. Any other problem
// refuses the file as before.
func TestConsumer_Handle_SegmentsFileDefinesANameTwice(t *testing.T) {
	t.Parallel()

	const (
		once  = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [alice]}\n"
		twice = once + "  - {name: beta, members: [bob]}\n"
		bad   = once + "  - {name: beta}\n"
	)

	event := func(segments string) flagsource.Event {
		out := setEvent(setOne, keyedBody(namedSeg), map[string]string{fileA: flagFile(1)})
		out.Marker = segments
		out.Files = append(out.Files, flagsource.File{
			Ref: ref(fileSeg), Kind: flagsource.FileSegments, Marker: segments, Bytes: []byte(segments),
		})

		return out
	}

	tests := []struct {
		name         string
		files        []string
		wantFlagSets int
		wantInvalid  int
	}{
		{name: "at the start", files: []string{twice}, wantFlagSets: 1},
		{name: "on a reload", files: []string{once, twice}, wantFlagSets: 1},
		{name: "with another problem", files: []string{bad}, wantInvalid: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)

			for _, file := range tt.files {
				rig.feed(event(file), pass(setOne))
			}

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Equal(t, tt.wantInvalid, status.InvalidCount, "%v", status.Invalid)
		})
	}
}
