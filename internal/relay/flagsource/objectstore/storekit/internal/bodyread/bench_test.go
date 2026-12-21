//go:build bench

package bodyread_test

import (
	"bytes"
	"io"
	"strings"
	"testing"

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
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = bodyread.Read(bytes.NewReader([]byte(body)), &length, limit)
		}
	})

	b.Run("no-content-length", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = bodyread.Read(io.NopCloser(strings.NewReader(body)), nil, limit)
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
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = bodyread.Read(strings.NewReader(data), nil, near)
			}
		})
	}
}
