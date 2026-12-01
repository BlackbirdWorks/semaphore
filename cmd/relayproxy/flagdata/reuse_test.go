package flagdata_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// manyFlags is a flag file of count flags; the flag named changed gets the value 2.
func manyFlags(count int, changed string) string {
	var text strings.Builder

	for i := range count {
		name := fmt.Sprintf("flag%03d", i)

		value := 1
		if name == changed {
			value = 2
		}

		fmt.Fprintf(&text, "%s:\n  variations: {v: %d, w: 0}\n  defaultRule: {variation: v}\n", name, value)
	}

	return text.String()
}

// Two passes of the flag data through the builder of the runtime: a pass in which one flag of a flag file changed
// reuses the other flags of the file. The flag file is a new object (its name holds its checksum), so the builder finds
// the object it replaces by the origin that the flag data sets: the place the file is read from.
func TestConsumer_FlagsReused(t *testing.T) {
	t.Parallel()

	const count = 200

	tests := []struct {
		name   string
		set    func(files map[string]string) flagsource.Event
		passOf func() flagsource.Event
	}{
		{
			name: "a flag set file",
			set: func(files map[string]string) flagsource.Event {
				return setEvent(setOne, setNoName, files)
			},
			passOf: func() flagsource.Event { return pass(setOne) },
		},
		{
			name:   "the flags section of the bootstrap file",
			set:    func(files map[string]string) flagsource.Event { return bootstrapSetOf(files) },
			passOf: func() flagsource.Event { return passWithBootstrap() },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)

			svc := flagdef.NewService()
			t.Cleanup(svc.Close)

			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})

			rig.feed(tt.set(map[string]string{fileA: manyFlags(count, "")}), tt.passOf())

			contents := rig.rec.all()
			require.Len(t, contents, 1)

			first, err := builder.Build(t.Context(), contents[0])
			require.NoError(t, err)
			builder.Commit(first)
			assert.Zero(t, first.Stats.FlagsReused, "a first build reuses nothing")

			rig.feed(tt.set(map[string]string{fileA: manyFlags(count, "flag007")}), tt.passOf())

			contents = rig.rec.all()
			require.Len(t, contents, 2)

			second, err := builder.Build(t.Context(), contents[1])
			require.NoError(t, err)

			assert.Equal(t, count-1, second.Stats.FlagsReused, "the flags of the file that did not change")
		})
	}
}

// The origin of every object that the flag data hands over is the hash of its connection and key, and the same file in
// two generations has the same origin although its object has another name.
func TestConsumer_ObjectOrigins(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne))
	rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}), pass(setOne))

	contents := rig.rec.all()
	require.Len(t, contents, 2)

	origins := func(content *flagruntime.Content) []uint64 {
		var out []uint64

		for _, obj := range content.Objects {
			if obj.Kind == flagruntime.KindFlags {
				out = append(out, obj.Origin)
			}
		}

		return out
	}

	assert.Equal(t, []uint64{flagruntime.OriginOf(connSrc, fileA)}, origins(contents[0]))
	assert.Equal(t, origins(contents[0]), origins(contents[1]))
	assert.NotZero(t, flagruntime.OriginOf("", ""))
}
