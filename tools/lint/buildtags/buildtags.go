// Package buildtags finds the custom build tags of //go:build lines, for the lint-build-tags task.
package buildtags

import (
	"fmt"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"regexp"
	"strings"
)

// automatic lists the tags the Go toolchain sets itself: operating systems, architectures, compilers, cgo, unix,
// race and the sanitizers, plus ignore (a file nothing builds).
var automatic = map[string]bool{
	"unix": true, "cgo": true, "race": true, "msan": true, "asan": true, "ignore": true, "gc": true, "gccgo": true,
	"aix": true, "android": true, "darwin": true, "dragonfly": true, "freebsd": true, "hurd": true, "illumos": true,
	"ios": true, "js": true, "linux": true, "nacl": true, "netbsd": true, "openbsd": true, "plan9": true,
	"solaris": true, "wasip1": true, "windows": true, "zos": true,
	"386": true, "amd64": true, "amd64p32": true, "arm": true, "armbe": true, "arm64": true, "arm64be": true,
	"loong64": true, "mips": true, "mipsle": true, "mips64": true, "mips64le": true, "mips64p32": true,
	"mips64p32le": true, "ppc": true, "ppc64": true, "ppc64le": true, "riscv": true, "riscv64": true, "s390": true,
	"s390x": true, "sparc": true, "sparc64": true, "wasm": true,
}

var release = regexp.MustCompile(`^go1\.[0-9]+$`)

// Custom returns the tags the //go:build line of a Go source file uses that the toolchain does not set itself.
// A file with no //go:build line, or one that does not parse as a constraint, gives an error only for the latter.
func Custom(src []byte) ([]string, error) {
	fset := token.NewFileSet()

	file, err := parser.ParseFile(fset, "", src, parser.PackageClauseOnly|parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("find the package clause: %w", err)
	}

	for _, group := range file.Comments {
		if group.End() > file.Package {
			break
		}

		for _, comment := range group.List {
			// A build line is a line comment: the text of a block comment is never one, whatever its lines say.
			line := strings.TrimSpace(comment.Text)
			if !strings.HasPrefix(line, "//") || !constraint.IsGoBuild(line) {
				continue
			}

			expr, err := constraint.Parse(line)
			if err != nil {
				return nil, fmt.Errorf("parse the build line: %w", err)
			}

			var custom []string

			seen := map[string]bool{}

			walk(expr, func(tag string) {
				if automatic[tag] || release.MatchString(tag) || seen[tag] {
					return
				}

				seen[tag] = true
				custom = append(custom, tag)
			})

			return custom, nil
		}
	}

	return nil, nil
}

func walk(expr constraint.Expr, visit func(string)) {
	switch e := expr.(type) {
	case *constraint.TagExpr:
		visit(e.Tag)
	case *constraint.NotExpr:
		walk(e.X, visit)
	case *constraint.AndExpr:
		walk(e.X, visit)
		walk(e.Y, visit)
	case *constraint.OrExpr:
		walk(e.X, visit)
		walk(e.Y, visit)
	}
}
