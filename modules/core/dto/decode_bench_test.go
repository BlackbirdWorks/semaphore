//go:build bench

package dto_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

// benchFlagFile is a JSON flag file of count flags: variations with a nested object, two targeting rules, a default
// rule and metadata.
func benchFlagFile(count int) []byte {
	var out strings.Builder

	_, _ = out.WriteString("{")

	for i := range count {
		if i > 0 {
			_, _ = out.WriteString(",")
		}

		fmt.Fprintf(&out, `"flag-%d":{"variations":{"on":true,"off":false,"cfg":{"a":1.5,"b":[1,2,3],"s":"hello"}},`+
			`"targeting":[{"name":"r1","query":"email ew \"@example.com\" and plan eq \"pro\"","variation":"on"},`+
			`{"name":"r2","query":"age gt 30","percentage":{"on":20,"off":80}}],`+
			`"defaultRule":{"variation":"off"},"metadata":{"owner":"team-%d","n":42}}`, i, i)
	}

	_, _ = out.WriteString("}")

	return []byte(out.String())
}

// BenchmarkConvertToFlagStruct_JSON measures the load of a JSON flag file of 10 and of 1500 flags.
func BenchmarkConvertToFlagStruct_JSON(b *testing.B) {
	for _, count := range []int{10, 1500} {
		data := benchFlagFile(count)

		b.Run(fmt.Sprintf("flags=%d", count), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))

			for b.Loop() {
				flags, err := dto.ConvertToFlagStruct(data, "json")
				require.NoError(b, err)
				require.Len(b, flags, count)
			}
		})
	}
}
