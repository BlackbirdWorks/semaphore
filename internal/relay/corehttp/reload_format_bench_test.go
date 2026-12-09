package corehttp_test

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
)

const (
	formatYAML = "yaml"
	formatJSON = "json"
	formatTOML = "toml"
)

// reloadFlagsText is a flag file of count flags in the given format. It holds the same flags as
// [loadtest.ManyFlagsYAMLChanged] (static, targeting and percentage rollout flags, in turn); the first changed flags
// track events, the others are the same text in every variant.
func reloadFlagsText(format string, count, changed int) string {
	var text strings.Builder

	if format == formatJSON {
		_, _ = text.WriteString("{")
	}

	for i := range count {
		track := i < changed

		switch format {
		case formatJSON:
			writeFlagJSON(&text, i, track)
		case formatTOML:
			writeFlagTOML(&text, i, track)
		default:
			writeFlagYAML(&text, i, track)
		}
	}

	if format == formatJSON {
		_, _ = text.WriteString("}")
	}

	return text.String()
}

func writeFlagYAML(text *strings.Builder, i int, track bool) {
	fmt.Fprintf(text, "flag-%d:\n  trackEvents: %t\n  variations:\n    A: true\n    B: false\n", i, track)

	switch i % 3 {
	case 0:
		_, _ = text.WriteString("  defaultRule:\n    variation: A\n")
	case 1:
		fmt.Fprintf(
			text,
			"  targeting:\n    - query: key eq \"user-%d\"\n      variation: A\n  defaultRule:\n    variation: B\n",
			i,
		)
	default:
		_, _ = text.WriteString("  defaultRule:\n    percentage:\n      A: 50\n      B: 50\n")
	}
}

func writeFlagJSON(text *strings.Builder, i int, track bool) {
	if i > 0 {
		_, _ = text.WriteString(",")
	}

	fmt.Fprintf(text, `"flag-%d":{"trackEvents":%t,"variations":{"A":true,"B":false},`, i, track)

	switch i % 3 {
	case 0:
		_, _ = text.WriteString(`"defaultRule":{"variation":"A"}}`)
	case 1:
		fmt.Fprintf(
			text,
			`"targeting":[{"query":"key eq \"user-%d\"","variation":"A"}],"defaultRule":{"variation":"B"}}`,
			i,
		)
	default:
		_, _ = text.WriteString(`"defaultRule":{"percentage":{"A":50,"B":50}}}`)
	}
}

func writeFlagTOML(text *strings.Builder, i int, track bool) {
	fmt.Fprintf(text, "[flag-%d]\ntrackEvents = %t\n[flag-%d.variations]\nA = true\nB = false\n", i, track, i)

	switch i % 3 {
	case 0:
		fmt.Fprintf(text, "[flag-%d.defaultRule]\nvariation = \"A\"\n", i)
	case 1:
		fmt.Fprintf(text, "[[flag-%d.targeting]]\nquery = 'key eq \"user-%d\"'\nvariation = \"A\"\n", i, i)
		fmt.Fprintf(text, "[flag-%d.defaultRule]\nvariation = \"B\"\n", i)
	default:
		fmt.Fprintf(text, "[flag-%d.defaultRule.percentage]\nA = 50\nB = 50\n", i)
	}
}

// BenchmarkReloadFormats measures the reload of one flag file in each format and at three sizes: the file does not
// change (the pass finds nothing to load), one in a hundred of its flags changes, or every flag changes. A changed
// file alternates between two variants, so the object changes in every round; the file is written outside the timed
// section. Allocations per operation are the evidence; time is noise below 5% on a busy machine.
func BenchmarkReloadFormats(b *testing.B) {
	for _, format := range []string{formatYAML, formatJSON, formatTOML} {
		for _, flags := range []int{100, 1000, 10000} {
			name := format + "/flags=" + strconv.Itoa(flags)

			b.Run(name+"/unchanged", func(b *testing.B) {
				rig := newV2With(b, &v2Options{flags: reloadFlagsText(format, flags, 0), flagsExt: format})

				// the first pass reads the files and the next ones find nothing: only those are timed, whatever b.N is
				rig.poll(b)

				b.ReportAllocs()

				for b.Loop() {
					rig.poll(b)
				}
			})

			for _, share := range []struct {
				name    string
				changed int
			}{{"changed=1pct", max(1, flags/100)}, {"changed=all", flags}} {
				b.Run(name+"/"+share.name, func(b *testing.B) {
					variants := [2][]byte{
						[]byte(reloadFlagsText(format, flags, 0)),
						[]byte(reloadFlagsText(format, flags, share.changed)),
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
			}
		}
	}
}
