package api_test

import (
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
)

// oracleHealth and oracleAdmin are the answers of the code that the allocation free forms replaced.
func oracleHealth(requestPath string) bool {
	return slices.Contains([]string{"/health", "/livez", "/readyz", "/startupz"}, path.Clean("/"+requestPath))
}

func oracleAdmin(requestPath string) bool {
	return strings.HasPrefix(path.Clean("/"+requestPath), "/admin/")
}

// generatedPaths is every path of up to four segments out of segments that matter to the cleaning (empty, dots,
// the health names, the admin prefix, encoded forms), with none, one or two leading slashes.
func generatedPaths() []string {
	segments := make([]string, 0, 20)
	segments = append(segments, "", ".", "..", "admin", "v1", ".h", "%2e", "é")

	for _, health := range []string{healthPath, livezPath, readyzPath, startupzPath} {
		name := strings.TrimPrefix(health, "/")
		segments = append(segments, name, name+".", name+"%2F")
	}

	paths := make([]string, 0, 1<<14)
	paths = append(paths, "")
	level := []string{""}

	for range 4 {
		next := make([]string, 0, len(segments)*len(level))

		for _, prefix := range level {
			for _, segment := range segments {
				joined := segment
				if prefix != "" {
					joined = prefix + "/" + segment
				}

				next = append(next, joined)
			}
		}

		paths = append(paths, next...)
		level = next
	}

	out := make([]string, 0, 5*len(paths))

	for _, p := range paths {
		out = append(out, p, "/"+p, "//"+p, p+"/", "/"+p+"/")
	}

	return out
}

func TestIsHealthPath_SameAsCleaningTheRequestPath(t *testing.T) {
	t.Parallel()

	for _, p := range generatedPaths() {
		assert.Equal(t, oracleHealth(p), api.IsHealthPath(p), "path %q", p)
	}
}

func TestIsAdminPath_SameAsCleaningTheRequestPath(t *testing.T) {
	t.Parallel()

	for _, p := range generatedPaths() {
		assert.Equal(t, oracleAdmin(p), api.IsAdminPath(p), "path %q", p)
	}
}

func TestIsHealthPath_Examples(t *testing.T) {
	t.Parallel()

	tests := []struct {
		path string
		want bool
	}{
		{path: "/health", want: true},
		{path: strings.TrimPrefix(readyzPath, "/"), want: true},
		{path: "//health", want: true},
		{path: "/health/", want: true},
		{path: "/x/../livez", want: true},
		{path: "/./readyz", want: true},
		{path: "/startupz", want: true},
		{path: "/healthz", want: false},
		{path: "/health/x", want: false},
		{path: "/%68ealth", want: false},
		{path: "/", want: false},
		{path: "", want: false},
		{path: "/ofrep/v1/evaluate/flags/flag-0", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, api.IsHealthPath(tt.path))
		})
	}
}
