// Package idioms provides go/analysis checks for repository rules that golangci-lint cannot express directly:
// loop waits (loopwait), time.Sleep outside testing/synctest bubbles (nosleep), indirect go helper() calls that
// invoke testify require or testing fatal methods (gorequire), time.Now in non-synctest root-module tests (wallclock),
// and error-text comparisons in non-test code (errtext).
package idioms

import (
	"go/ast"
	"go/token"
	"regexp"
	"strings"

	"golang.org/x/tools/go/analysis"
)

var allowPattern = regexp.MustCompile(`^//\s*idioms:allow\s+([a-z]+)(.*)$`)

type allowEntry struct {
	pos  token.Pos
	used bool
}

type allowTracker struct {
	fset     *token.FileSet
	analyzer string
	byFile   map[string]map[int]*allowEntry
	comment  map[string]map[int]bool
}

func newAllowTracker(pass *analysis.Pass, analyzer string) *allowTracker {
	t := &allowTracker{
		fset:     pass.Fset,
		analyzer: analyzer,
		byFile:   map[string]map[int]*allowEntry{},
		comment:  map[string]map[int]bool{},
	}

	for _, file := range pass.Files {
		for _, cg := range file.Comments {
			for _, c := range cg.List {
				pos := pass.Fset.Position(c.Pos())
				if t.comment[pos.Filename] == nil {
					t.comment[pos.Filename] = map[int]bool{}
				}

				// Record every line spanned by this comment so multi-line comment blocks stay connected.
				endPos := pass.Fset.Position(c.End())
				for ln := pos.Line; ln <= endPos.Line; ln++ {
					t.comment[pos.Filename][ln] = true
				}

				matches := allowPattern.FindStringSubmatch(strings.TrimSpace(c.Text))
				if matches == nil || matches[1] != analyzer {
					continue
				}

				rest := strings.TrimSpace(matches[2])
				if !strings.HasPrefix(rest, ":") || strings.TrimSpace(rest[1:]) == "" {
					pass.Reportf(c.Pos(), "idioms:allow %s requires ': <reason>'", analyzer)
					continue
				}

				if t.byFile[pos.Filename] == nil {
					t.byFile[pos.Filename] = map[int]*allowEntry{}
				}

				t.byFile[pos.Filename][pos.Line] = &allowEntry{pos: c.Pos()}
			}
		}
	}

	return t
}

func (t *allowTracker) isAllowed(pos token.Pos) bool {
	p := t.fset.Position(pos)
	entries := t.byFile[p.Filename]
	if len(entries) == 0 {
		return false
	}

	// Same-line inline comment.
	if e, ok := entries[p.Line]; ok {
		e.used = true
		return true
	}

	// Walk upward across contiguous comment lines immediately above the finding.
	comments := t.comment[p.Filename]
	for ln := p.Line - 1; ln >= 1 && comments[ln]; ln-- {
		if e, ok := entries[ln]; ok {
			e.used = true
			return true
		}
	}

	return false
}

func (t *allowTracker) reportUnused(pass *analysis.Pass) {
	for _, entries := range t.byFile {
		for _, e := range entries {
			if !e.used {
				pass.Reportf(e.pos, "unused idioms:allow %s directive", t.analyzer)
			}
		}
	}
}

func isTestFile(pass *analysis.Pass, pos token.Pos) bool {
	return strings.HasSuffix(pass.Fset.Position(pos).Filename, "_test.go")
}

func isTestFileObj(pass *analysis.Pass, f *ast.File) bool {
	return strings.HasSuffix(pass.Fset.Position(f.Pos()).Filename, "_test.go")
}
