package exporter

import (
	"fmt"
	"strconv"
	"strings"
	"text/template"
	"text/template/parse"

	"github.com/blackbirdworks/semaphore/pkgs/csvfield"
)

// Two paths make a CSV row safe, depending on the shape of the template.
//
// A template of the shape of the default ones (fields separated by semicolons, one line end at the end, see
// [cellTemplate]) is exact: every field is its own cell, so the value of a field goes through [csvfield.Field] (via
// [csvCell]) before the template prints it, and a value cannot forge a cell or a row.
//
// Any other template is the choice of the operator and gets the raw typed values, as the template always did: it can
// index a map or slice a string. The row it renders is made safe afterwards, see [safeRow]. Such a template is exact
// only when it quotes the cells that hold user-controlled text, as in "{{ .UserKey }}": a value with a semicolon in
// an unquoted cell cannot be told from a real separator once the row is rendered.

// pair is the size of a field and its separator.
const pair = 2

// cellTemplate reports whether the template has the shape of the default CSV templates: one field of the event
// (a plain field such as .UserKey, no function, no method call, no condition), then a semicolon, and so on, with a
// line feed as the last text.
func cellTemplate(csvTemplate *template.Template) bool {
	if csvTemplate == nil || csvTemplate.Tree == nil || csvTemplate.Root == nil {
		return false
	}

	nodes := csvTemplate.Root.Nodes
	if len(nodes) < pair || len(nodes)%pair != 0 {
		return false
	}

	for i, node := range nodes {
		if i%pair == 0 {
			if !plainField(node) {
				return false
			}

			continue
		}

		text, ok := node.(*parse.TextNode)
		if !ok {
			return false
		}

		want := ";"
		if i == len(nodes)-1 {
			want = "\n"
		}

		if string(text.Text) != want {
			return false
		}
	}

	return true
}

// plainField reports whether the node prints one field of the event: {{ .Name }}.
func plainField(node parse.Node) bool {
	action, ok := node.(*parse.ActionNode)
	if !ok || action.Pipe == nil || len(action.Pipe.Decl) != 0 || len(action.Pipe.Cmds) != 1 {
		return false
	}

	args := action.Pipe.Cmds[0].Args
	if len(args) != 1 {
		return false
	}

	field, ok := args[0].(*parse.FieldNode)
	if !ok || len(field.Ident) != 1 {
		return false
	}

	switch field.Ident[0] {
	case "Kind", "ContextKind", "UserKey", "Key", "Variation", "Version", "Source", "Value", "Metadata",
		"EvaluationContext", "TrackingDetails", "FlagSet", "LastUsed", "WindowStart", "WindowEnd",
		"CreationDate", "Default", "Count", "FormattedDate":
		return true
	default:
		return false
	}
}

// csvCell returns the safe form of a field for a [cellTemplate]: a string, and any value that is not a plain number
// or boolean (a map, a slice, a struct), goes through [csvfield.Field] after it is rendered to the text that the
// template prints, so that no value starts a new row or a formula. A number, a boolean and nil keep their plain
// form: a numeric -1 stays -1.
func csvCell(value any) any {
	switch typed := value.(type) {
	case nil:
		return nil
	case string:
		return csvfield.Field(typed)
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return typed
	default:
		return csvfield.Field(fmt.Sprint(typed))
	}
}

// separators end a cell of a custom template: the semicolon of the default templates and the comma.
const separators = ";,"

// safeRow makes the row that a custom template rendered safe. One execution is one row: the row text, without its
// line end, is split into cells at every semicolon and comma outside a quoted cell (RFC 4180 quoting), each cell is
// unquoted and passed through [csvfield.Field] (a formula gets a leading apostrophe, a line break becomes a space,
// a cell with a delimiter or a quote is quoted again), a cell that is a plain number is kept as it is, and the row is
// written with its own line feed (none when the template printed none). A row whose quotes do not balance is one
// cell, made safe as a whole.
func safeRow(rendered []byte) []byte {
	row, hadLineEnd := strings.CutSuffix(string(rendered), "\n")
	row = strings.TrimSuffix(row, "\r")

	out, ok := appendCells(make([]byte, 0, len(row)+len(rendered)), row)
	if !ok {
		out = append(out[:0], csvfield.Field(row)...)
	}

	if hadLineEnd {
		out = append(out, '\n')
	}

	return out
}

// appendCells appends the safe cells of the row to out, and reports false when a quoted cell is malformed.
func appendCells(out []byte, row string) ([]byte, bool) {
	for pos := 0; ; {
		cell, next, ok := nextCell(row, pos)
		if !ok {
			return out, false
		}

		out = append(out, safeCell(cell)...)

		if next >= len(row) {
			return out, true
		}

		out = append(out, row[next])

		pos = next + 1
	}
}

// nextCell reads the cell that starts at pos and returns its unquoted text, the position of the separator that ends
// it (len(row) at the end of the row) and false when a quoted cell is malformed.
func nextCell(row string, pos int) (string, int, bool) {
	if pos >= len(row) || row[pos] != '"' {
		end := strings.IndexAny(row[pos:], separators)
		if end < 0 {
			return row[pos:], len(row), true
		}

		return row[pos : pos+end], pos + end, true
	}

	var text []byte

	for i := pos + 1; i < len(row); i++ {
		if row[i] != '"' {
			text = append(text, row[i])

			continue
		}

		if i+1 < len(row) && row[i+1] == '"' {
			text = append(text, '"')

			i++

			continue
		}

		// The closing quote ends the row or is followed by a separator.
		if i+1 == len(row) || strings.IndexByte(separators, row[i+1]) >= 0 {
			return string(text), i + 1, true
		}

		return "", 0, false
	}

	return "", 0, false
}

// safeCell is [csvfield.Field] for a cell of a custom template, except that a plain number stays as it is.
func safeCell(cell string) string {
	if plainNumber(cell) {
		return cell
	}

	return csvfield.Field(cell)
}

// plainNumber reports whether the cell is a decimal number (digits, a point, a minus sign, an exponent) that
// [strconv.ParseFloat] reads: a negative number is not a formula. A leading plus sign, a name such as Inf or NaN and
// a hexadecimal form are not plain numbers.
func plainNumber(cell string) bool {
	if cell == "" || strings.Trim(cell, "0123456789.-+eE") != "" {
		return false
	}

	if cell[0] != '-' && (cell[0] < '0' || cell[0] > '9') {
		return false
	}

	_, err := strconv.ParseFloat(cell, 64)

	return err == nil
}
