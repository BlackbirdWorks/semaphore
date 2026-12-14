// Package tomlgroups cuts a TOML flag file into groups of flags, so that the decoder of the library, which looks a table
// up among its siblings by a scan, reads n flags in n times the size of a group and not in n squared steps. It is for
// the loader of the flag files only: its rules (a flag is a top-level table, one run per flag) are those of a flag
// file, and the cuts of a file may change with the library that reads it.
package tomlgroups

import (
	"bytes"

	"github.com/pelletier/go-toml/v2/unstable"
)

// Cut cuts a TOML file at the header of a table, every size flags (a flag is a top-level table, with its
// sub-tables and its arrays of tables). The groups, put end to end, are the file. It gives nil, so that the file
// is decoded whole, when the file has a key outside a table, when a flag is written in two places that do not touch,
// or when the file does not parse (the decoder gives its error). The cuts are made at the start of the line of a header
// that the parser of the library read, so a header in a string or a comment is never one.
func Cut(data []byte, size int) [][]byte {
	if size < 1 {
		return nil
	}

	var parser unstable.Parser

	cutter := tomlCutter{seen: map[string]struct{}{}, size: size, last: "", flags: 0, cuts: nil}

	parser.Reset(data)

	for parser.NextExpression() {
		if !cutter.read(data, parser.Expression()) {
			return nil
		}
	}

	if parser.Error() != nil || len(cutter.cuts) == 0 {
		return nil
	}

	groups := make([][]byte, 0, len(cutter.cuts)+1)
	from := 0

	for _, cut := range cutter.cuts {
		groups = append(groups, data[from:cut])
		from = cut
	}

	return append(groups, data[from:])
}

// tomlCutter notes the flags of a TOML file as the parser reads them, and where a group of them starts.
type tomlCutter struct {
	seen map[string]struct{}
	last string
	// cuts are the offsets of the starts of the groups after the first.
	cuts  []int
	size  int
	flags int
}

// read notes an expression of the file. It reports false when the file cannot be cut.
func (c *tomlCutter) read(data []byte, expr *unstable.Node) bool {
	if expr.Kind != unstable.Table && expr.Kind != unstable.ArrayTable {
		// a key before the first table is not in a flag
		return len(c.seen) > 0
	}

	keys := expr.Key()
	if !keys.Next() {
		return false
	}

	name := string(keys.Node().Data)
	if _, isSeen := c.seen[name]; isSeen {
		// a flag is written in one run: its sub-tables follow it, and no other flag comes between
		return name == c.last
	}

	c.seen[name], c.last = struct{}{}, name
	c.flags++

	if c.flags > 1 && c.flags%c.size == 1%c.size {
		c.cuts = append(c.cuts, bytes.LastIndexByte(data[:keys.Node().Raw.Offset], '\n')+1)
	}

	return true
}
