package flagfile_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
)

const benchRule = "    - name: rule-%d\n      query: plan eq \"pro\"\n      percentage:\n" +
	"        on: 50\n        off: 50\n"

// BenchmarkDuplicateNames_YAML reads a YAML flag file of 300 flags with rules, with no duplicate.
func BenchmarkDuplicateNames_YAML(b *testing.B) {
	var builder strings.Builder

	for i := range 300 {
		fmt.Fprintf(&builder, "flag-%d:\n  variations:\n    on: true\n    off: false\n  targeting:\n", i)

		for j := range 5 {
			fmt.Fprintf(&builder, benchRule, j)
		}

		_, _ = builder.WriteString("  defaultRule:\n    variation: off\n")
	}

	data := []byte(builder.String())

	b.ReportAllocs()

	for b.Loop() {
		_ = flagfile.DuplicateNames(data, formatYAML)
	}
}
