package resolver_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// BenchmarkNormalizeID measures the key of an id that is already normalised, and of one that is not.
func BenchmarkNormalizeID(b *testing.B) {
	for _, tt := range []struct{ name, id string }{
		{"normalised", "user-1234567890-abcdef"},
		{"upper", "User-1234567890-ABCDEF"},
		{"padded", "  user-1234567890-abcdef "},
		{"unicode", "Üser-1234567890-abcdef"},
	} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				resolver.NormalizeID(resolver.NormalizeTrimLower, tt.id)
			}
		})
	}
}
