//go:build bench

package bodyread_test

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/internal/bodyread"
)

// BenchmarkReadBody measures the body read of the object stores for a small body and a large limit, with and without
// a Content-Length.
func BenchmarkReadBody(b *testing.B) {
	const limit = 16 << 20

	body := strings.Repeat("x", 4<<10)
	length := int64(len(body))

	b.Run("content-length", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			_, err := bodyread.Read(bytes.NewReader([]byte(body)), &length, limit)
			require.NoError(b, err)
		}
	})

	b.Run("no-content-length", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			_, err := bodyread.Read(io.NopCloser(strings.NewReader(body)), nil, limit)
			require.NoError(b, err)
		}
	})

	// near the limit: the body is the limit, one under it, and half of it
	const near = 4 << 20

	sizes := map[string]int{"body-is-limit": near, "body-is-limit-minus-one": near - 1, "body-is-half": near / 2}

	for name, size := range sizes {
		data := strings.Repeat("y", size)

		b.Run("no-content-length/"+name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := bodyread.Read(strings.NewReader(data), nil, near)
				require.NoError(b, err)
			}
		})
	}
}
