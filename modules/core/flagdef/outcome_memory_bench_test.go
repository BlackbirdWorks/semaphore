package flagdef_test

import (
	"fmt"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// memoryFlag is a flag of rules named rules, each with a name, and keys string entries of metadata of its own.
func memoryFlag(rules, keys int) *flagdef.InternalFlag {
	list := make([]flagdef.Rule, rules)
	for i := range list {
		list[i] = flagdef.Rule{
			Name: new("rule-" + strconv.Itoa(i)), Query: new(`plan eq "pro"`), VariationResult: new("on"),
		}
	}

	flg := &flagdef.InternalFlag{
		Variations:  &map[string]*any{"on": new(any(true))},
		Rules:       &list,
		DefaultRule: &flagdef.Rule{VariationResult: new("on")},
	}

	if keys > 0 {
		meta := make(map[string]any, keys)
		for i := range keys {
			meta["key-"+strconv.Itoa(i)] = "value-" + strconv.Itoa(i)
		}

		flg.Metadata = &meta
	}

	return flg
}

// BenchmarkInternalFlagIsValid_KeptBytesPerFlag reports the heap that validating flags keeps, per flag: the bytes
// retained once the flags are loaded and the garbage is collected, less what the same flags held before they were
// validated. It is the memory of the shared metadata of the answers (and the compiled queries, the same text for
// every flag).
func BenchmarkInternalFlagIsValid_KeptBytesPerFlag(b *testing.B) {
	for _, shape := range []struct{ rules, keys, flags int }{
		{2, 0, 2000}, {5, 5, 2000}, {5, 50, 2000}, {20, 50, 1000}, {1000, 50, 20},
	} {
		b.Run(fmt.Sprintf("rules=%d/keys=%d", shape.rules, shape.keys), func(b *testing.B) {
			var kept float64

			for range b.N {
				svc := flagdef.NewService()
				flags := make([]*flagdef.InternalFlag, shape.flags)

				for i := range flags {
					flags[i] = memoryFlag(shape.rules, shape.keys)
				}

				before := heapInUse()

				for _, flg := range flags {
					require.NoError(b, flg.IsValid(svc))
				}

				after := heapInUse()
				kept = (after - before) / float64(shape.flags)

				runtime.KeepAlive(flags)
			}

			b.ReportMetric(kept, "kept-B/flag")
		})
	}
}
