//go:build bench

package flagruntime_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// BenchmarkBuild_InlinedSegmentManyFlags is the build of a flag set whose 1000 flags all use one static segment of
// 10000 ids, with the bounds of the segment at their ceilings. It reports time and bytes only.
func BenchmarkBuild_InlinedSegmentManyFlags(b *testing.B) {
	const (
		flagsCount = 1000
		ids        = 10000
	)

	members := make([]string, ids)
	for i := range members {
		members[i] = fmt.Sprintf("user-%05d", i)
	}

	doc := segHeader + "  - name: audience\n    members: [" + strings.Join(members, ", ") + "]\n"
	flags := manyFlagsYAML(flagsCount)

	for _, bound := range []struct {
		name  string
		bytes int
	}{{name: "default bound", bytes: 0}, {name: "64MiB bound", bytes: 64 << 20}} {
		b.Run(bound.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				builder := flagruntime.NewBuilder(newService(b), flagruntime.BuilderOptions{
					Inline: &flagruntime.InlineLimits{
						IDs: 10000, Bytes: 1 << 20, FlagBytes: 4 << 20, FlagSetBytes: bound.bytes,
					},
				})

				built, err := builder.Build(b.Context(), audienceContent(b, flags, doc, []string{keyA}))
				require.NoError(b, err)

				set := built.Runtime.FlagSets["a"]
				require.NotNil(b, set)

				inlined, _ := set.InProcess("f00")
				_ = inlined
			}
		})
	}
}
