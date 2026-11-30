// Package fixture reads and checks the fixture files of a test package: the expected outputs and the sample
// documents under its testdata/fixtures directory.
//
// A test package embeds the directory once and passes the embedded file system to every call:
//
//	//go:embed testdata/fixtures
//	var fixturesFS embed.FS
//
//	func TestX(t *testing.T) {
//		fixture.Assert(t, fixturesFS, "help_root.txt", got)
//	}
//
// Names are relative to testdata/fixtures. A test never reads a fixture path from the disk.
//
// To rewrite the fixtures from the output of the tests, run them with UPDATE_FIXTURES=1 (not in parallel with the
// other tests of the package, and review the diff): [Assert] writes the file in the source tree instead of comparing.
// [CheckUsage] fails for a fixture that no test of its package names, and for a test that reads the fixture
// directory by path (a comment may name it).
//
// This package is not [github.com/blackbirdworks/semaphore/testhelpers/fixtures], which holds shared constants.
package fixture
