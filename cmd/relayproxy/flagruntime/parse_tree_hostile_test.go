package flagruntime_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// chunkFlags writes count flags named f00000, f00001, ... whose value is the one given by value(i).
func chunkFlags(count int, value func(i int) int) string {
	var text strings.Builder

	for i := range count {
		text.WriteString(treeFlag(fmt.Sprintf("f%05d", i), value(i), ""))
	}

	return text.String()
}

// TestBuilder_Build_ReusedFlagsChunks reads files around the size of one decode chunk (128 flags): what changed is
// read again, what did not is taken over, and a name that is written twice, whatever the chunk of each copy, is the
// decode error of the whole file with the text the engine parser gives.
func TestBuilder_Build_ReusedFlagsChunks(t *testing.T) {
	t.Parallel()

	same := func(int) int { return 1 }
	flip := func(i int) int { return 1 + i%2 }
	counts := []int{127, 128, 129, 257}

	for _, count := range counts {
		tests := []struct {
			name       string
			after      string
			wantReused int
			wantReason bool
		}{
			{
				name:       "nothing changes",
				after:      chunkFlags(count, same),
				wantReused: 0,
			}, // the bytes are the same: the object is not read
			{
				name:       "every flag differs by one byte",
				after:      chunkFlags(count, func(int) int { return 2 }),
				wantReused: 0,
			},
			{
				name: "the first and the last flag change",
				after: chunkFlags(count, func(i int) int {
					if i == 0 || i == count-1 {
						return 3
					}

					return 1
				}),
				wantReused: count - 2,
			},
			{
				name:       "the first flag is written again at the end",
				after:      chunkFlags(count, same) + treeFlag("f00000", 2, ""),
				wantReason: true,
			},
			{
				name:       "the last flag is written again after the first",
				after:      treeFlag("f00000", 1, "") + chunkFlags(count, same),
				wantReason: true,
			},
			{
				name:       "a flag of the second chunk is written again in the first",
				after:      chunkFlags(count, same) + treeFlag(fmt.Sprintf("f%05d", min(count-1, 128)), 2, ""),
				wantReason: true,
			},
			{name: "values alternate", after: chunkFlags(count, flip), wantReused: (count + 1) / 2},
		}

		for _, tt := range tests {
			t.Run(fmt.Sprintf("%d flags, %s", count, tt.name), func(t *testing.T) {
				t.Parallel()

				before := chunkFlags(count, same)
				built := treeBuild(t, controlplane.FormatYAML, before, tt.after)
				got := answerOf(t, built)

				if tt.wantReason {
					assert.Equal(t, flagruntime.ObjectInvalid, got.status.State)
					assert.Equal(t, readerReason(t, controlplane.FormatYAML, tt.after), got.status.Reason,
						"the message of the engine parser")
					assert.Len(t, got.flags, count, "the last good content is kept")

					return
				}

				assert.Equal(t, tt.wantReused, built.Stats.FlagsReused, "flags taken over")

				fresh := answerOf(t, treeBuild(t, controlplane.FormatYAML, tt.after))
				assert.Equal(t, fresh.flags, got.flags, "the flags of a first build")
				assert.Equal(t, fresh.status.UnknownFields, got.status.UnknownFields)
			})
		}
	}
}

// TestBuilder_Build_ReusedFlagsShapes reads files where a flag has the text it had before and something around it
// changed, and checks that what is taken over is what may be, and that the answer is the one of a first build.
func TestBuilder_Build_ReusedFlagsShapes(t *testing.T) {
	t.Parallel()

	two := treeFlag("a", 1, "") + treeFlag("b", 2, "")

	tests := []struct {
		name       string
		before     string
		after      string
		wantReused int
	}{
		{
			name: "the texts of two flags are swapped", before: two,
			after: treeFlag("a", 2, "") + treeFlag("b", 1, ""), wantReused: 0,
		},
		{
			name: "the flags change places", before: two,
			after: treeFlag("b", 2, "") + treeFlag("a", 1, ""), wantReused: 2,
		},
		{
			name: "a document start, comments and a blank line around the flags", before: two,
			after:      "# head\n---\n" + treeFlag("a", 1, "") + "\n# between\n" + treeFlag("b", 2, "") + "# tail\n",
			wantReused: 2,
		},
		{
			name: "a flag is renamed and keeps its text", before: two,
			after: treeFlag("a", 1, "") + treeFlag("c", 2, ""), wantReused: 1,
		},
		{
			name: "an anchor that no alias uses is another text", before: two,
			after:      "a: &x\n" + strings.TrimPrefix(treeFlag("a", 1, ""), "a:\n") + treeFlag("b", 2, ""),
			wantReused: 1,
		},
		{
			name: "a flag is written in flow style", before: two,
			after:      "a: {variations: {v: 1, w: 0}, defaultRule: {variation: v}}\n" + treeFlag("b", 2, ""),
			wantReused: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			built := treeBuild(t, controlplane.FormatYAML, tt.before, tt.after)
			got := answerOf(t, built)
			fresh := answerOf(t, treeBuild(t, controlplane.FormatYAML, tt.after))

			assert.Equal(t, tt.wantReused, built.Stats.FlagsReused, "flags taken over")
			assert.Equal(t, fresh.flags, got.flags, "the flags of a first build")
			assert.Equal(t, fresh.status.Rejected, got.status.Rejected)
			assert.Equal(t, fresh.status.UnknownFieldPaths, got.status.UnknownFieldPaths)
		})
	}
}

// TestBuilder_Build_ReusedFlagsSetChange changes the flag sets that serve a flags object together with one of its
// flags: the flags a set serves are the ones of a build that had no earlier generation.
func TestBuilder_Build_ReusedFlagsSetChange(t *testing.T) {
	t.Parallel()

	first := treeFlag("a", 1, "") + treeFlag("b", 2, "")
	second := treeFlag("a", 1, "") + treeFlag("b", 3, "")

	tests := []struct {
		name string
		sets []controlplane.FlagSet
	}{
		{name: "the key changes", sets: []controlplane.FlagSet{fset(treeSetName, src(treeFlagsName), keyB)}},
		{name: "a set is renamed", sets: []controlplane.FlagSet{fset("other", src(treeFlagsName), keyA)}},
		{
			name: "a second set serves the object",
			sets: []controlplane.FlagSet{
				fset(treeSetName, src(treeFlagsName), keyA),
				fset("two", src(treeFlagsName), keyB),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			object := obj(flagruntime.KindFlags, []byte(second))
			next := content(2, objs{treeFlagsName: object, setsName: setsObj(t, tt.sets...)})

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			base, err := builder.Build(context.Background(), treeContent(t, 1, controlplane.FormatYAML, first))
			require.NoError(t, err)
			builder.Commit(base)

			got, err := builder.Build(context.Background(), next)
			require.NoError(t, err)

			want, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), next)
			require.NoError(t, err)

			assert.Equal(t, marshalSets(t, want), marshalSets(t, got))
			assert.Len(t, got.Runtime.FlagSets, len(want.Runtime.FlagSets))
		})
	}
}

// marshalSets is the flags of every flag set of a candidate, as JSON, by set and flag name.
func marshalSets(t *testing.T, built *flagruntime.Built) map[string]map[string]string {
	t.Helper()

	out := map[string]map[string]string{}

	for name, set := range built.Runtime.FlagSets {
		out[name] = map[string]string{}

		for flagName, flag := range set.Flags {
			data, err := jsonv2.Marshal(flag, jsonkit.Wire())
			require.NoError(t, err)

			out[name][flagName] = string(data)
		}
	}

	return out
}

// TestBuilder_Build_ReusedFlagsConcurrent reads the running generation from several goroutines while the next ones are
// built from it and committed: the flags that are shared are only read (run with -race).
func TestBuilder_Build_ReusedFlagsConcurrent(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	text := func(round int) string {
		return chunkFlags(300, func(i int) int {
			if i%50 == 0 {
				return 1 + round%7
			}

			return 1
		})
	}

	running, err := builder.Build(context.Background(), treeContent(t, 1, controlplane.FormatYAML, text(0)))
	require.NoError(t, err)
	builder.Commit(running)

	set := running.Runtime.FlagSets[treeSetName]
	done := make(chan struct{})

	var readers sync.WaitGroup

	// the readers stop and are waited for when the test ends, also when a require below fails
	t.Cleanup(func() {
		close(done)
		readers.Wait()
	})

	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}

				for name := range set.Flags {
					flag, ok := set.Flag(name)
					assert.True(t, ok)

					_, marshalErr := jsonv2.Marshal(flag, jsonkit.Wire())
					assert.NoError(t, marshalErr)
				}
			}
		})
	}

	for round := 1; round <= 5; round++ {
		built, buildErr := builder.Build(
			context.Background(),
			treeContent(t, uint64(round+1), controlplane.FormatYAML, text(round)),
		)
		require.NoError(t, buildErr)
		assert.Positive(t, built.Stats.FlagsReused)
		builder.Commit(built)
	}
}

// TestBuilder_Build_ReusedFlagsRenamedObject reads a flags object that appears under a new name, as a source does that
// names its objects by their content: the flags of the object that was read from the same place are taken over, and
// nothing is taken over from an object read from another place or from an unknown one.
func TestBuilder_Build_ReusedFlagsRenamedObject(t *testing.T) {
	t.Parallel()

	const place uint64 = 7

	three := treeFlag("a", 1, "") + treeFlag("b", 2, "") + treeFlag("c", 3, "")
	changed := treeFlag("a", 1, "") + treeFlag("b", 2, "") + treeFlag("c", 4, "")

	tests := []struct {
		name       string
		origin     uint64
		nextOrigin uint64
		wantReused int
	}{
		{name: "the same place", origin: place, nextOrigin: place, wantReused: 2},
		{name: "another place", origin: place, nextOrigin: 8, wantReused: 0},
		{name: "no origin before", origin: 0, nextOrigin: place, wantReused: 0},
		{name: "no origin after", origin: place, nextOrigin: 0, wantReused: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			sets := setsObj(t, fset(treeSetName, src("f-1", "f-2"), keyA))

			object := func(text string, origin uint64) flagruntime.Object {
				o := obj(flagruntime.KindFlags, []byte(text))
				o.Origin = origin

				return o
			}

			first, err := builder.Build(context.Background(),
				content(1, objs{"f-1": object(three, tt.origin), setsName: sets}))
			require.NoError(t, err)
			builder.Commit(first)

			// the second name replaces the first
			sets = setsObj(t, fset(treeSetName, src("f-2"), keyA))
			next := content(2, objs{"f-2": object(changed, tt.nextOrigin), setsName: sets})

			got, err := builder.Build(context.Background(), next)
			require.NoError(t, err)

			want, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), next)
			require.NoError(t, err)

			assert.Equal(t, tt.wantReused, got.Stats.FlagsReused, "flags taken over")
			assert.Equal(
				t,
				marshalSets(t, want),
				marshalSets(t, got),
				"the flags of a build with no earlier generation",
			)
		})
	}
}
