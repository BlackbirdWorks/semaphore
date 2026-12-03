//go:build bench

package corehttp_test

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
)

const (
	formatJSON = "json"
	formatTOML = "toml"
)

// reloadFlagsText is a flag file of n flags in the given format. It holds the same flags as
// [loadtest.ManyFlagsYAMLChanged] (static, targeting and percentage rollout flags, in turn); the first changed flags
// track events, the others are the same text in every variant.
func reloadFlagsText(format string, count, changed int) string {
	var text strings.Builder

	if format == formatJSON {
		text.WriteString("{")
	}

	for i := range count {
		track := i < changed

		switch format {
		case formatJSON:
			if i > 0 {
				text.WriteString(",")
			}

			fmt.Fprintf(&text, `"flag-%d":{"trackEvents":%t,"variations":{"A":true,"B":false},`, i, track)

			switch i % 3 {
			case 0:
				text.WriteString(`"defaultRule":{"variation":"A"}}`)
			case 1:
				fmt.Fprintf(
					&text,
					`"targeting":[{"query":"key eq \"user-%d\"","variation":"A"}],"defaultRule":{"variation":"B"}}`,
					i,
				)
			default:
				text.WriteString(`"defaultRule":{"percentage":{"A":50,"B":50}}}`)
			}
		case formatTOML:
			fmt.Fprintf(&text, "[flag-%d]\ntrackEvents = %t\n[flag-%d.variations]\nA = true\nB = false\n", i, track, i)

			switch i % 3 {
			case 0:
				fmt.Fprintf(&text, "[flag-%d.defaultRule]\nvariation = \"A\"\n", i)
			case 1:
				fmt.Fprintf(&text, "[[flag-%d.targeting]]\nquery = 'key eq \"user-%d\"'\nvariation = \"A\"\n", i, i)
				fmt.Fprintf(&text, "[flag-%d.defaultRule]\nvariation = \"B\"\n", i)
			default:
				fmt.Fprintf(&text, "[flag-%d.defaultRule.percentage]\nA = 50\nB = 50\n", i)
			}
		default:
			fmt.Fprintf(&text, "flag-%d:\n  trackEvents: %t\n  variations:\n    A: true\n    B: false\n", i, track)

			switch i % 3 {
			case 0:
				text.WriteString("  defaultRule:\n    variation: A\n")
			case 1:
				fmt.Fprintf(
					&text,
					"  targeting:\n    - query: key eq \"user-%d\"\n      variation: A\n  defaultRule:\n    variation: B\n",
					i,
				)
			default:
				text.WriteString("  defaultRule:\n    percentage:\n      A: 50\n      B: 50\n")
			}
		}
	}

	if format == formatJSON {
		text.WriteString("}")
	}

	return text.String()
}

// BenchmarkReloadFormats measures the reload of one flag file in each format, at three sizes: the file changes in every
// round (1% of its flags are edited, so the parse of the whole file is what the round costs), or it does not change
// and the pass finds nothing to load. Allocations per operation are the evidence; time is noise below 5%.
func BenchmarkReloadFormats(b *testing.B) {
	for _, format := range []string{"yaml", formatJSON, formatTOML} {
		for _, flags := range []int{100, 1000, 10000} {
			name := format + "/flags=" + strconv.Itoa(flags)

			b.Run(name+"/changed", func(b *testing.B) {
				variants := [2][]byte{
					[]byte(reloadFlagsText(format, flags, 0)),
					[]byte(reloadFlagsText(format, flags, max(1, flags/100))),
				}

				rig := newV2With(b, &v2Options{flags: string(variants[0]), flagsExt: format})

				b.ReportAllocs()

				for i := 0; b.Loop(); i++ {
					b.StopTimer()

					rig.flags[flagsObject] = variants[(i+1)%2]
					rig.publish(b)

					b.StartTimer()

					rig.poll(b)
				}
			})

			b.Run(name+"/unchanged", func(b *testing.B) {
				rig := newV2With(b, &v2Options{flags: reloadFlagsText(format, flags, 0), flagsExt: format})

				b.ReportAllocs()

				for b.Loop() {
					rig.poll(b)
				}
			})
		}
	}
}
