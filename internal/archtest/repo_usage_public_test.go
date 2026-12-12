package archtest_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// publicUsageDir is the public, versioned reader of the usage counts. A control plane imports it without the relay.
const publicUsageDir = "../../sdk/v1/usage"

// TestUsagePublic_PathAndName fails when the public package is not at sdk/v1/usage with the package name usage (so a
// v2 changes the import line and nothing else), or when anything exists under the old usage/ directory.
func TestUsagePublic_PathAndName(t *testing.T) {
	t.Parallel()

	files, err := filepath.Glob(filepath.Join(publicUsageDir, "*.go"))
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for _, path := range files {
		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, parser.PackageClauseOnly)
		require.NoError(t, parseErr)

		assert.Contains(t, []string{"usage", "usage_test"}, file.Name.Name, "package clause of %s", filepath.Base(path))
	}

	// the leaf packages of the family keep their names
	for dir, name := range map[string]string{
		"store": "store", "adapters/valkeystore": "valkeystore", "adapters/redisstore": "redisstore",
		"adapters/postgresstore":  "postgresstore",
		"adapters/mongostore":     "mongostore",
		"adapters/dynamodbstore":  "dynamodbstore",
		"adapters/dynamodbrollup": "dynamodbrollup",
		"usagetest":               "usagetest", "internal/kvstore": "kvstore", "internal/dynamoitems": "dynamoitems",
	} {
		assertPackageName(t, filepath.Join(publicUsageDir, dir), name)
	}

	// the helper packages that moved to internal/usagekit keep their names too
	for dir, name := range map[string]string{
		"layout": "layout", "sqlstate": "sqlstate", "mongoschema": "mongoschema", "dynamoschema": "dynamoschema",
	} {
		assertPackageName(t, filepath.Join(usagekitDir, dir), name)
	}

	_, statErr := os.Stat("../../usage")
	assert.True(t, os.IsNotExist(statErr), "the old usage/ directory must not exist")
}

// assertPackageName fails when the directory has no Go file, or a file whose package clause is not name (or name_test).
func assertPackageName(t *testing.T, dir, name string) {
	t.Helper()

	leaf, err := filepath.Glob(filepath.Join(dir, "*.go"))
	require.NoError(t, err)
	require.NotEmpty(t, leaf, dir)

	for _, path := range leaf {
		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, parser.PackageClauseOnly)
		require.NoError(t, parseErr)

		assert.Contains(t, []string{name, name + "_test"}, file.Name.Name, "package clause of %s", path)
	}
}

// publicUsageModule is the import path of the public usage family.
const publicUsageModule = "github.com/blackbirdworks/semaphore/sdk/v1/usage"

// usagekitDir and usagekitModule are the helper packages of the family (key layout, SQLSTATE, DynamoDB and MongoDB
// schemas) that the exporters and the relay share with the adapters; users never import them, and they follow the
// same import boundary as the public packages.
const (
	usagekitDir    = "../../internal/usagekit"
	usagekitModule = "github.com/blackbirdworks/semaphore/internal/usagekit"
)

// usageProductFiles lists the non-test Go files of the public usage packages (the package, store,
// adapters/valkeystore and usagetest) and of internal/usagekit, as paths.
func usageProductFiles(t *testing.T) []string {
	t.Helper()

	var files []string

	for _, dir := range []string{publicUsageDir, usagekitDir} {
		err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}

			if !entry.IsDir() && strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
				files = append(files, path)
			}

			return nil
		})
		require.NoError(t, err)
	}

	require.NotEmpty(t, files)

	return files
}

// pkgGoRedis is the client library of the redisstore adapter, the only public usage package that may import it.
const pkgGoRedis = "github.com/redis/go-redis/v9"

// pkgPgx is the module of the PostgreSQL driver, the only public usage packages that may import it are the
// postgresstore adapter and the sqlstate package that it shares with the exporter.
const pkgPgx = "github.com/jackc/pgx/v5"

// pkgMongo is the module of the MongoDB driver, the only public usage packages that may import it are the mongostore
// adapter and the mongoschema package that it shares with the exporter.
const pkgMongo = "go.mongodb.org/mongo-driver/v2"

// pkgAWS is the module of the AWS SDK for Go v2, the only public usage packages that may import it are the
// dynamodbstore and dynamodbrollup adapters and the internal dynamoitems package that they share (dynamoschema stays
// free of it).
const pkgAWS = "github.com/aws/aws-sdk-go-v2"

// driverAllowed reports that the file may import the client library: go-redis in the redisstore adapter only, pgx in
// the postgresstore adapter and sqlstate only, the MongoDB driver in the mongostore adapter and mongoschema only, the
// AWS SDK in the dynamodbstore and dynamodbrollup adapters and dynamoitems only, and valkey-go anywhere else.
func driverAllowed(path, importPath string) bool {
	slashed := filepath.ToSlash(path)
	inRedis := strings.Contains(slashed, "/adapters/redisstore/")
	inPgx := strings.Contains(slashed, "/adapters/postgresstore/") || strings.Contains(slashed, "/sqlstate/")
	inMongo := strings.Contains(slashed, "/adapters/mongostore/") || strings.Contains(slashed, "/mongoschema/")

	switch {
	case importPath == pkgGoRedis:
		return inRedis
	case underModule(importPath, pkgPgx):
		return inPgx
	case underModule(importPath, pkgMongo):
		return inMongo
	case underModule(importPath, pkgAWS):
		return strings.Contains(slashed, "/adapters/dynamodbstore/") ||
			strings.Contains(slashed, "/adapters/dynamodbrollup/") ||
			strings.Contains(slashed, "/internal/dynamoitems/")
	case importPath == pkgValkeyGo:
		return !inRedis && !inPgx && !inMongo
	}

	return false
}

// underModule reports that the import path is the module or a package of it.
func underModule(importPath, module string) bool {
	return importPath == module || strings.HasPrefix(importPath, module+"/")
}

// inUsageFamily reports that the import path is a package of the public usage family or of its helpers.
func inUsageFamily(importPath string) bool {
	return importPath == publicUsageModule || strings.HasPrefix(importPath, publicUsageModule+"/") ||
		strings.HasPrefix(importPath, usagekitModule+"/")
}

// TestUsagePublic_ImportBoundary fails when a public usage package imports anything but the standard library, valkey-go
// (not in adapters/redisstore), go-redis (in adapters/redisstore only) and the other packages of the family: no
// internal package of the repository, no relay, no exporter framework, no huma, no tracing library. Only usagetest
// (test support) may import package testing and a testing library.
func TestUsagePublic_ImportBoundary(t *testing.T) {
	t.Parallel()

	for _, path := range usageProductFiles(t) {
		src, readErr := os.ReadFile(path)
		require.NoError(t, readErr)

		file, parseErr := parser.ParseFile(token.NewFileSet(), path, src, parser.ImportsOnly)
		require.NoError(t, parseErr)

		support := strings.Contains(filepath.ToSlash(path), "/usagetest/")

		for _, spec := range file.Imports {
			importPath, _ := strconv.Unquote(spec.Path.Value)
			first, _, _ := strings.Cut(importPath, "/")
			standard := !strings.Contains(first, ".")
			family := inUsageFamily(importPath)
			testSupport := support &&
				(importPath == "testing" || strings.HasPrefix(importPath, "github.com/stretchr/testify"))

			if strings.HasPrefix(importPath, publicUsageModule+"/usagetest") && !support {
				family = false
			}

			if importPath == "testing" && !support {
				standard = false
			}

			allowed := standard || driverAllowed(path, importPath) || family || testSupport
			assert.True(t, allowed, "%s imports %s", path, importPath)
		}
	}
}

// TestUsagePublic_NoImportAlias fails on an aliased import in the public usage packages, except the one file of
// package usage that must import both valkey-go and the adapter, which share the name valkey.
func TestUsagePublic_NoImportAlias(t *testing.T) {
	t.Parallel()

	const aliasFile = "sdk/v1/usage/valkey.go"

	for _, path := range usageProductFiles(t) {
		src, readErr := os.ReadFile(path)
		require.NoError(t, readErr)

		file, parseErr := parser.ParseFile(token.NewFileSet(), path, src, parser.ImportsOnly)
		require.NoError(t, parseErr)

		for _, spec := range file.Imports {
			if spec.Name == nil || strings.HasSuffix(filepath.ToSlash(path), aliasFile) {
				continue
			}

			assert.Failf(t, "aliased import", "%s aliases %s", path, spec.Path.Value)
		}
	}
}
