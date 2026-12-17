package boundedio_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// BenchmarkReadSized reads a body of 1500 bytes under a limit of 1 MiB, with the length declared right, absent, too
// small and absurdly large.
func BenchmarkReadSized(b *testing.B) {
	const (
		limit = 1 << 20
		huge  = 4 << 30
	)

	body := strings.Repeat("x", 1500)

	for _, testCase := range []struct {
		name string
		size int64
	}{
		{"declared exact", int64(len(body))},
		{"declared absent", -1},
		{"declared too small", 100},
		{"declared huge", huge},
	} {
		b.Run(testCase.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				data, err := boundedio.ReadSized(bytes.NewReader([]byte(body)), testCase.size, limit)
				require.NoError(b, err)
				require.Len(b, data, len(body))
			}
		})
	}
}
