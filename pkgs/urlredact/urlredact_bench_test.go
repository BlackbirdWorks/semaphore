package urlredact_test

import (
	"fmt"
	"net"
	"net/url"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// BenchmarkRedactURLError reports the cost of the reduction for the errors that a log line meets: most hold no URL.
func BenchmarkRedactURLError(b *testing.B) {
	opErr := &net.OpError{Op: dialOp, Net: "tcp", Err: message("connection refused")}
	password := testsecret.Decode("U0VDUkVUTUFSS0VSLWJlbmNo")
	rawURL := "https://user:" + password + "@h.example/a?sig=" + password

	tests := []struct {
		err  error
		name string
	}{
		{name: "two wrappers over an OpError", err: fmt.Errorf("a: %w", fmt.Errorf("b: %w", opErr))},
		{name: "a wrapper over a join of three", err: fmt.Errorf("a: %w", joined(message("x"), message("y"), opErr))},
		{name: "a wrapper over a URL error", err: fmt.Errorf("a: %w", &url.Error{Op: get, URL: rawURL, Err: opErr})},
	}

	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				//nolint:errcheck // benchmark measures steady-state call
				_ = urlredact.RedactURLError(tt.err)
			}
		})
	}
}
