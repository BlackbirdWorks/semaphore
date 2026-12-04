package retrieverconf

import (
	"fmt"
	"regexp"
	"strings"
)

var camelToKebabRegex = regexp.MustCompile("([a-z0-9])([A-Z])")

// Error reports an invalid retriever configuration.
type Error struct {
	property string
	kind     string
}

// NewError returns an error for an invalid property of a retriever kind.
func NewError(property, kind string) *Error {
	return &Error{
		property: property,
		kind:     kind,
	}
}

func (e *Error) Error() string {
	return fmt.Sprintf("invalid retriever: no %q property found for kind %q", e.property, e.kind)
}

// CliErrorMessage returns the message shown to the command line user.
func (e *Error) CliErrorMessage() string {
	kebab := camelToKebabRegex.ReplaceAllString(e.property, "${1}-${2}")

	return fmt.Sprintf("invalid retriever: no %q property found for kind %q", strings.ToLower(kebab), e.kind)
}
