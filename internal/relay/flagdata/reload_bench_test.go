//go:build bench

package flagdata_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	benchFlags   = 1000
	benchTenEach = 100
)

// reloadRig is a consumer whose generations are built by a builder, as the relay does.
type reloadRig struct {
	cons    *flagdata.Consumer
	builder *flagruntime.Builder
	rec     *recorder
	seen    int
}

// benchFlagText is count realistic flags named prefix-0 to prefix-(count-1): plain, rule, percentage and scheduled
// shapes in turn. variant changes the value of the variation "A" of the first flag only.
func benchFlagText(prefix string, count, variant int) string {
	var text strings.Builder

	for i := range count {
		first := i == 0

		value := "true"
		if first && variant%2 == 1 {
			value = "false"
		}

		fmt.Fprintf(&text, "%s-%d:\n  trackEvents: %t\n  variations:\n    A: %s\n    B: false\n",
			prefix, i, i%4 == 0, value)

		switch i % 4 {
		case 0:
			_, _ = text.WriteString("  defaultRule:\n    variation: A\n")
		case 1:
			fmt.Fprintf(&text, "  targeting:\n    - name: r1\n      query: country eq \"FR\" and age gt %d\n"+
				"      variation: A\n    - query: key eq \"user-%d\"\n      variation: B\n"+
				"  defaultRule:\n    variation: B\n", i%90, i)
		case 2:
			_, _ = text.WriteString("  defaultRule:\n    percentage:\n      A: 30\n      B: 70\n")
		default:
			_, _ = text.WriteString("  defaultRule:\n    percentage:\n      A: 0\n      B: 100\n  scheduledRollout:\n" +
				"    - date: 2000-01-01T00:00:00Z\n      defaultRule:\n        percentage:\n          A: 50\n          B: 50\n" +
				"    - date: 2100-01-01T00:00:00Z\n      defaultRule:\n        percentage:\n          A: 100\n          B: 0\n")
		}
	}

	return text.String()
}

func newReloadRig(b *testing.B) *reloadRig {
	b.Helper()

	svc := flagdef.NewService()
	b.Cleanup(svc.Close)

	rec := &recorder{}

	return &reloadRig{
		cons:    flagdata.New(&flagdata.Config{Applier: rec, Now: newFakeClock().Now}),
		builder: flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{}),
		rec:     rec,
	}
}

// read hands the events to the consumer and builds every generation that they raise; it gives their number.
func (r *reloadRig) read(b *testing.B, events ...flagsource.Event) int {
	b.Helper()

	for i := range events {
		r.cons.Handle(context.Background(), &events[i])
	}

	all := r.rec.all()
	built := 0

	for ; r.seen < len(all); r.seen++ {
		out, err := r.builder.Build(context.Background(), all[r.seen])
		require.NoError(b, err)
		r.builder.Commit(out)

		built++
	}

	return built
}

// reloadEvents is the read of a flag set of files of count flags each, with the first file in the given variant.
func reloadEvents(files, count, variant int) []flagsource.Event {
	var set strings.Builder

	_, _ = set.WriteString("apiKeys: [key-a]\nflags:\n")

	bodies := make(map[string]string, files)

	for i := range files {
		key := fmt.Sprintf("flags/f%d.yaml", i)
		fvariant := 0

		if i == 0 {
			fvariant = variant
		}

		_, _ = set.WriteString("  - {key: " + key + "}\n")
		bodies[key] = benchFlagText(fmt.Sprintf("f%d", i), count, fvariant)
	}

	return []flagsource.Event{setEvent(setOne, set.String(), bodies), pass(setOne)}
}

// BenchmarkReloadCold is the first read of one flag file of 1,000 flags, built.
func BenchmarkReloadCold(b *testing.B) {
	events := reloadEvents(1, benchFlags, 0)

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		rig := newReloadRig(b)
		require.Equal(b, 1, rig.read(b, events...))
	}
}

// BenchmarkReloadChanged is the read of the file after one flag of it changed, built.
func BenchmarkReloadChanged(b *testing.B) {
	variants := [2][]flagsource.Event{reloadEvents(1, benchFlags, 0), reloadEvents(1, benchFlags, 1)}
	rig := newReloadRig(b)
	require.Equal(b, 1, rig.read(b, variants[0]...))

	b.ReportAllocs()
	b.ResetTimer()

	i := 0

	for b.Loop() {
		i++

		require.Equal(b, 1, rig.read(b, variants[i%2]...))
	}
}

// BenchmarkReloadUnchanged is a poll that finds the file as it was.
func BenchmarkReloadUnchanged(b *testing.B) {
	events := reloadEvents(1, benchFlags, 0)
	rig := newReloadRig(b)
	require.Equal(b, 1, rig.read(b, events...))

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		require.Zero(b, rig.read(b, events...))
	}
}

// BenchmarkReloadOneOfTenChanged is the read of a flag set of ten files of 100 flags after one of them changed.
func BenchmarkReloadOneOfTenChanged(b *testing.B) {
	variants := [2][]flagsource.Event{reloadEvents(10, benchTenEach, 0), reloadEvents(10, benchTenEach, 1)}
	rig := newReloadRig(b)
	require.Equal(b, 1, rig.read(b, variants[0]...))

	b.ReportAllocs()
	b.ResetTimer()

	i := 0

	for b.Loop() {
		i++

		require.Equal(b, 1, rig.read(b, variants[i%2]...))
	}
}

// benchTOMLText is count flags in TOML: plain, rule and percentage shapes in turn.
func benchTOMLText(count int) string {
	var text strings.Builder

	for i := range count {
		fmt.Fprintf(&text, "[t-%d]\ntrackEvents = %t\n[t-%d.variations]\nA = true\nB = false\n", i, i%4 == 0, i)

		switch i % 3 {
		case 0:
			fmt.Fprintf(&text, "[t-%d.defaultRule]\nvariation = \"A\"\n", i)
		case 1:
			fmt.Fprintf(
				&text,
				"[[t-%d.targeting]]\nname = \"r1\"\nquery = 'country eq \"FR\" and age gt %d'\nvariation = \"A\"\n"+
					"[t-%d.defaultRule]\nvariation = \"B\"\n",
				i,
				i%90,
				i,
			)
		default:
			fmt.Fprintf(&text, "[t-%d.defaultRule.percentage]\nA = 30\nB = 70\n", i)
		}
	}

	return text.String()
}

// BenchmarkReloadScale is the first read of one TOML or YAML flag file of n flags: the time per flag shows whether it
// grows with n.
func BenchmarkReloadScale(b *testing.B) {
	for _, format := range []string{"toml", "yaml"} {
		for _, count := range []int{1000, 10000} {
			b.Run(fmt.Sprintf("%s/%d", format, count), func(b *testing.B) {
				body := benchTOMLText(count)
				if format == "yaml" {
					body = benchFlagText("s", count, 0)
				}

				key := "flags/big." + format
				events := []flagsource.Event{
					setEvent(setOne, "apiKeys: [key-a]\nflags:\n  - {key: "+key+"}\n", map[string]string{key: body}),
					pass(setOne),
				}

				b.ReportAllocs()
				b.ResetTimer()

				for b.Loop() {
					rig := newReloadRig(b)
					require.Equal(b, 1, rig.read(b, events...))
				}
			})
		}
	}
}

// BenchmarkReloadChangedScale is the read of one YAML flag file of n flags after one flag of it changed: the time per
// flag shows whether a reload grows with n, as the first read does (BenchmarkReloadScale).
func BenchmarkReloadChangedScale(b *testing.B) {
	for _, count := range []int{1000, 10000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			variants := [2][]flagsource.Event{reloadEvents(1, count, 0), reloadEvents(1, count, 1)}
			rig := newReloadRig(b)
			require.Equal(b, 1, rig.read(b, variants[0]...))

			b.ReportAllocs()
			b.ResetTimer()

			i := 0

			for b.Loop() {
				i++

				require.Equal(b, 1, rig.read(b, variants[i%2]...))
			}
		})
	}
}
