package usage_test

import (
	"embed"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/testhelpers/apisurface"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// TestPublicAPISnapshot pins the exported Go API of the usage SDK: the package itself, the layout of its keys, the
// reply codes, the stores and their adapters, and the schemas. The declarations of every non-test file (signatures,
// types, exported fields, constants; no bodies or comments) are printed in a stable order and compared with
// testdata/fixtures/api.txt, so a removed or changed name, a field or a constant fails here and an added one is seen in
// the diff of the fixture.
//
// A line that disappears or changes breaks a user of the SDK: it needs a new major path, not an edit of the fixture. A
// line that is only added is compatible: run the test with UPDATE_FIXTURES=1 and commit the file with the change.
func TestPublicAPISnapshot(t *testing.T) {
	t.Parallel()

	dirs := []string{
		".", "layout", "replycode", "store", "usagetest", "dynamoschema", "mongoschema", "sqlstate",
		"adapters/dynamodbstore", "adapters/mongostore", "adapters/postgresstore", "adapters/redisstore",
		"adapters/valkeystore",
	}

	var out strings.Builder

	for _, dir := range dirs {
		_, _ = out.WriteString("## sdk/v1/usage" + strings.TrimPrefix("/"+filepath.ToSlash(dir), "/.") + "\n")

		for _, decl := range apisurface.Declarations(t, dir) {
			_, _ = out.WriteString(decl + "\n")
		}

		_, _ = out.WriteString("\n")
	}

	fixture.Assert(t, fixturesFS, "api.txt", out.String())
}
