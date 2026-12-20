package fixture

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const embedDirective = "go:embed " + Dir

// CheckUsage walks the source tree at root and fails the test for every package that has a fixtures directory and
//   - does not embed it with //go:embed testdata/fixtures,
//   - has a fixture whose file name no test file of the package contains, or
//   - has a test file that reads the fixtures directory by its path instead of through this package.
func CheckUsage(tb testing.TB, root string) {
	tb.Helper()

	var problems []string

	walkErr := filepath.WalkDir(root, func(dir string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			return nil
		}

		if name := entry.Name(); name == ".git" || name == "node_modules" || name == "vendor" {
			return filepath.SkipDir
		}

		if filepath.ToSlash(dir) != "" && strings.HasSuffix(filepath.ToSlash(dir), "/"+Dir) {
			pkg := filepath.Dir(filepath.Dir(dir))
			problems = append(problems, checkPackage(tb, root, pkg)...)
		}

		return nil
	})
	require.NoError(tb, walkErr)

	require.Empty(tb, problems, "fixtures of the packages are not used as the rules say")
}

// checkPackage returns the problems of one package directory.
func checkPackage(tb testing.TB, root, pkg string) []string {
	tb.Helper()

	rel, err := filepath.Rel(root, pkg)
	require.NoError(tb, err)

	tests, err := filepath.Glob(filepath.Join(pkg, "*_test.go"))
	require.NoError(tb, err)

	var (
		problems []string
		sources  = make([]string, 0, len(tests))
		embedded bool
	)

	for _, file := range tests {
		raw, readErr := os.ReadFile(file) //nolint:gosec // path supplied by the calling test
		require.NoError(tb, readErr)

		sources = append(sources, string(raw))

		for line := range strings.SplitSeq(string(raw), "\n") {
			switch {
			case strings.Contains(line, embedDirective):
				embedded = true
			case strings.HasPrefix(strings.TrimSpace(line), "//"): // a comment may name the directory
			case strings.Contains(line, Dir):
				problems = append(
					problems,
					rel+": "+filepath.Base(file)+" reads "+Dir+" by path: "+strings.TrimSpace(line),
				)
			}
		}
	}

	if !embedded {
		problems = append(problems, rel+": no test file embeds the fixtures with //"+embedDirective)
	}

	var names []string

	walkErr := filepath.WalkDir(
		filepath.Join(pkg, filepath.FromSlash(Dir)),
		func(_ string, entry fs.DirEntry, err error) error {
			if err == nil && !entry.IsDir() {
				names = append(names, entry.Name())
			}

			return err
		},
	)
	require.NoError(tb, walkErr)

	for _, name := range names {
		if !slices.ContainsFunc(sources, func(source string) bool { return strings.Contains(source, name) }) {
			problems = append(problems, rel+": fixture "+name+" is used by no test")
		}
	}

	return problems
}
