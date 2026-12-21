package goroutinelabels

import (
	"fmt"
	"runtime/pprof"
	"strconv"
	"strings"
)

// Count counts, in a goroutine profile in text form (debug level 1), the goroutines that carry the label
// key=value. A header "N @ ..." stands for N goroutines with the same stack and labels, and the labels line can hold
// other labels besides ours.
func Count(dump, key, value string) int {
	want := fmt.Sprintf("%q:%q", key, value)
	total, group := 0, 0

	for line := range strings.SplitSeq(dump, "\n") {
		if count, _, found := strings.Cut(line, " @ "); found {
			parsed, err := strconv.Atoi(count)
			if err == nil {
				group = parsed
			}

			continue
		}

		if strings.HasPrefix(line, "# labels: {") && strings.Contains(line, want) {
			total += group
		}
	}

	return total
}

// Live counts the goroutines of the running process that carry the label key=value.
func Live(key, value string) int {
	var dump strings.Builder

	//nolint:errcheck // best-effort goroutine dump for leak diagnostics
	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

	return Count(dump.String(), key, value)
}
