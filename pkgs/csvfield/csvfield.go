package csvfield

import (
	"strings"
)

// formulaPrefixes are the first characters that a spreadsheet reads as the start of a formula.
const formulaPrefixes = "=+-@\t\r\n"

// delimiters are the characters that end a cell in the CSV templates of the relay (the default templates use a
// semicolon, a custom one can use a comma) or that mark a quoted cell.
const delimiters = ";,\""

// space turns a line break into a space.
func space(r rune) rune {
	if r == '\r' || r == '\n' {
		return ' '
	}

	return r
}

// Field returns value as a safe CSV cell. A line break becomes a space, so that a value never starts another row.
// A cell that starts with one of = + - @ tab, carriage return or newline gets a leading apostrophe, so that a
// spreadsheet shows it as text instead of running it. A cell with a semicolon, a comma or a double quote is quoted as
// RFC 4180 says: the quote is doubled. Any other value is returned as it is.
func Field(value string) string {
	if value == "" {
		return value
	}

	if strings.ContainsAny(value[:1], formulaPrefixes) {
		value = "'" + value
	}

	if strings.ContainsAny(value, "\r\n") {
		value = strings.Map(space, value)
	}

	if strings.ContainsAny(value, delimiters) {
		value = `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
	}

	return value
}
