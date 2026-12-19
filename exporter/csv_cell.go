package exporter

import (
	"bytes"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"text/template"
	"text/template/parse"

	"github.com/blackbirdworks/semaphore/pkgs/csvfield"
)

// Two paths make a CSV row safe, depending on the shape of the template.
//
// A template whose top level is only literal text and plain actions ({{ .UserKey }}, {{ index .TrackingDetails "x" }},
// {{ .Value | printf "%v" }}) is compiled once, when it is parsed by [ParseTemplate]: every action is wrapped in a
// function that makes the value it yields safe as cell content, and the literal text is written as the template has
// it. A value therefore cannot forge a cell or a row, and the text of the template (line breaks, separators, quotes,
// a literal +1) stays as the operator wrote it. See [prepareCSV] and [renderCSV].
//
// A template with a control structure at the top level (if, range, with, template, define) or a variable declaration
// cannot be compiled this way. Its rendered rows are made safe afterwards, line by line, see [safeRow]: such a
// template is exact only when it quotes the cells that hold user-controlled text, as in "{{ .UserKey }}", and a value
// with a line break or a semicolon in an unquoted cell cannot be told from the template's own text.

const (
	// safeName is the name of the associated template that holds the compiled form of a CSV template.
	safeName = "csv#safe"
	// rowName marks a template that cannot be compiled: it takes the row pass.
	rowName = "csv#row"

	funcPlain        = "__csv_plain"
	funcPlainQuoted  = "__csv_plain_quoted"
	funcComputed     = "__csv_computed"
	funcComputedQuot = "__csv_computed_quoted"
)

// prepareCSV compiles the template for CSV output, once. It must run before the template is shared: it adds the cell
// functions to the template and one associated template. A template that cannot be compiled gets a marker, and takes
// the row pass.
func prepareCSV(csvTemplate *template.Template) {
	if csvTemplate == nil || csvTemplate.Tree == nil || csvTemplate.Root == nil ||
		csvTemplate.Lookup(safeName) != nil || csvTemplate.Lookup(rowName) != nil {
		return
	}

	tree := csvTemplate.Tree.Copy()

	if len(csvTemplate.Templates()) > 1 || !wrapActions(tree.Root.Nodes) {
		_, _ = csvTemplate.New(rowName).Parse("row")

		return
	}

	csvTemplate.Funcs(template.FuncMap{
		funcPlain:        func(v any) string { return cellText(v, false, false) },
		funcPlainQuoted:  func(v any) string { return cellText(v, true, false) },
		funcComputed:     func(v any) string { return cellText(v, false, true) },
		funcComputedQuot: func(v any) string { return cellText(v, true, true) },
	})

	_, err := csvTemplate.AddParseTree(safeName, tree)
	if err != nil {
		_, _ = csvTemplate.New(rowName).Parse("row")
	}
}

// wrapActions rewrites every action of the top level into a call of a cell function around the original pipeline,
// and reports false when a node is anything but text or an action without declaration.
func wrapActions(nodes []parse.Node) bool {
	for _, node := range nodes {
		switch typed := node.(type) {
		case *parse.TextNode:
		case *parse.ActionNode:
			if typed.Pipe == nil || len(typed.Pipe.Decl) != 0 {
				return false
			}
		default:
			return false
		}
	}

	for i, node := range nodes {
		action, ok := node.(*parse.ActionNode)
		if !ok {
			continue
		}

		quoted := i > 0 && i+1 < len(nodes) && textEndsWith(nodes[i-1], '"') && textStartsWith(nodes[i+1], '"')
		name := cellFunc(directField(action.Pipe), quoted)

		cmd := &parse.CommandNode{
			NodeType: parse.NodeCommand,
			Pos:      action.Pos,
			Args:     []parse.Node{parse.NewIdentifier(name).SetPos(action.Pos), action.Pipe},
		}

		nodes[i] = &parse.ActionNode{
			NodeType: parse.NodeAction,
			Pos:      action.Pos,
			Line:     action.Line,
			Pipe: &parse.PipeNode{
				NodeType: parse.NodePipe,
				Pos:      action.Pos,
				Line:     action.Line,
				Cmds:     []*parse.CommandNode{cmd},
			},
		}
	}

	return true
}

// cellFunc names the function for an action: a plain field keeps its text as text, a computed value (a function or a
// pipeline) also keeps a plain number as it is; a quoted cell only gets the quote doubled.
func cellFunc(direct, quoted bool) string {
	switch {
	case direct && quoted:
		return funcPlainQuoted
	case direct:
		return funcPlain
	case quoted:
		return funcComputedQuot
	default:
		return funcComputed
	}
}

// directField reports whether the pipeline is a single field or variable: {{ .UserKey }}.
func directField(pipe *parse.PipeNode) bool {
	if len(pipe.Cmds) != 1 || len(pipe.Cmds[0].Args) != 1 {
		return false
	}

	switch pipe.Cmds[0].Args[0].(type) {
	case *parse.FieldNode, *parse.VariableNode, *parse.DotNode:
		return true
	default:
		return false
	}
}

func textEndsWith(node parse.Node, b byte) bool {
	text, ok := node.(*parse.TextNode)

	return ok && len(text.Text) > 0 && text.Text[len(text.Text)-1] == b
}

func textStartsWith(node parse.Node, b byte) bool {
	text, ok := node.(*parse.TextNode)

	return ok && len(text.Text) > 0 && text.Text[0] == b
}

// cellText is the text of one action as cell content. A number or a boolean stays plain (a numeric -1 is not a
// formula); a computed value whose text is a plain number does too. Any other text is quoted by [csvfield.Field],
// or, when the template quotes the cell itself, only made safe inside the quotes.
func cellText(value any, quoted, computed bool) string {
	if value == nil {
		// what the template prints for a missing value
		return "<no value>"
	}

	text := fmt.Sprint(value)

	if isNumberOrBool(reflect.TypeOf(value).Kind()) && (text == "true" || text == "false" || plainNumber(text)) {
		return text
	}

	if computed && plainNumber(text) {
		return text
	}

	if quoted {
		return quotedText(text)
	}

	return csvfield.Field(text)
}

// isNumberOrBool reports whether the kind is a boolean or a number.
func isNumberOrBool(kind reflect.Kind) bool {
	return kind == reflect.Bool || (kind >= reflect.Int && kind <= reflect.Uint64) ||
		kind == reflect.Float32 || kind == reflect.Float64
}

// quotedText makes text safe inside a cell that the template quotes: the formula guard, line breaks as spaces, and
// the quote doubled.
func quotedText(text string) string {
	if text == "" {
		return text
	}

	if strings.ContainsAny(text[:1], "=+-@\t\r") {
		text = "'" + text
	}

	text = strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' {
			return ' '
		}

		return r
	}, text)

	return strings.ReplaceAll(text, `"`, `""`)
}

// renderCSV renders the event data with the template and makes the result safe: through the compiled form when the
// template has one, else by the row pass. A template that was not prepared (not made by [ParseTemplate]) is prepared
// on a copy.
func renderCSV(csvTemplate *template.Template, data any) ([]byte, error) {
	if csvTemplate != nil && csvTemplate.Lookup(safeName) == nil && csvTemplate.Lookup(rowName) == nil {
		clone, err := csvTemplate.Clone()
		if err == nil {
			prepareCSV(clone)

			csvTemplate = clone
		}
	}

	var buf bytes.Buffer

	safe := csvTemplate.Lookup(safeName)
	if safe != nil {
		err := safe.Execute(&buf, data)
		if err != nil {
			return nil, fmt.Errorf("execute template: %w", err)
		}

		return buf.Bytes(), nil
	}

	err := csvTemplate.Execute(&buf, data)
	if err != nil {
		return nil, fmt.Errorf("execute template: %w", err)
	}

	return safeRow(buf.Bytes()), nil
}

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

// safeRow makes the rows that a custom template with control structures rendered safe, line by line: each line is
// split into cells at every semicolon and comma outside a quoted cell (RFC 4180 quoting), each cell is unquoted and
// passed through [csvfield.Field] (a formula gets a leading apostrophe, a cell with a delimiter or a quote is quoted
// again), a cell that is a plain number is kept as it is, and the line ends of the template are kept. A line whose
// quotes do not balance is one cell, made safe as a whole.
func safeRow(rendered []byte) []byte {
	out := make([]byte, 0, len(rendered)+len(rendered)/8)

	for rest := string(rendered); rest != ""; {
		line, tail, hasLF := strings.Cut(rest, "\n")
		rest = tail

		line, hadCR := strings.CutSuffix(line, "\r")

		cells, ok := appendCells(out, line)
		if ok {
			out = cells
		} else {
			out = append(out, csvfield.Field(line)...)
		}

		if hadCR {
			out = append(out, '\r')
		}

		if hasLF {
			out = append(out, '\n')
		}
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
