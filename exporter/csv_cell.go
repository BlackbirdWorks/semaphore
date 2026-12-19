package exporter

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/pkgs/csvfield"
)

// csvCell returns the form of a field that a CSV template prints: the one place where a value becomes a cell. A
// string, and any value that is not a plain number or boolean (a map, a slice, a struct), goes through
// [csvfield.Field] after it is rendered to the text that the template prints, so that no value starts a new row or a
// formula. A number, a boolean and nil keep their plain form: a numeric -1 stays -1.
func csvCell(value any) any {
	switch typed := value.(type) {
	case nil:
		return nil
	case string:
		return csvString(typed)
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return typed
	default:
		return csvfield.Field(fmt.Sprint(typed))
	}
}

// csvString is [csvCell] for a field that is always a string.
func csvString(value string) string {
	return csvfield.Field(value)
}
