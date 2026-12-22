package flagdef

import (
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// A client that evaluates in a 32-bit process (the WebAssembly module of the in-process providers is built for a
// 32-bit target) reads an integer above 2^31-1 or below -2^31 wrongly: the variation wraps, and a comparison with such
// a literal can miss. Floats that are not integers agree with the relay. The route cannot tell the width of the
// client, so a flag with such a number is not served to any in-process client (see [InternalFlag.WideNumberRefusal]).
const (
	minInt32      = math.MinInt32
	maxInt32      = math.MaxInt32
	minWideDigits = 10 // math.MinInt32 and math.MaxInt32 have 10 digits
)

// WideNumberRefusalPrefix starts the reason of a flag that is refused for a number outside the 32-bit range.
const WideNumberRefusalPrefix = "the flag holds an integer outside the 32-bit range (-2147483648 to 2147483647), " +
	"which an in-process client built for 32 bits reads wrongly; evaluate it on the relay; the number is in: "

// WideNumberRefusal returns the reason to refuse the flag to in-process clients because it holds an integer outside
// the 32-bit range, or an empty string for a flag that is safe. It looks at the value of every variation (a number
// that is an integer, also a float with no fraction, as the wire form does not tell them apart (1.5e10, 15000000000.0
// and 1e10 are all integers; 2147483648.5 is not); a number inside an
// object or an array is read as a float by the client and does not count), and at every number literal of every query
// of the rules, the default rule and the scheduled steps. It does a full walk of the flag: call it once when the flag
// is loaded, not per request.
func (f *InternalFlag) WideNumberRefusal() string {
	return wideNumberRefusal(f, "")
}

func wideNumberRefusal(flag *InternalFlag, where string) string {
	if reason := wideVariation(flag, where); reason != "" {
		return reason
	}

	if flag.Rules != nil {
		for i := range *flag.Rules {
			if wideLiteral((*flag.Rules)[i].GetQuery()) {
				return fmt.Sprintf("%s%srule %d", WideNumberRefusalPrefix, where, i)
			}
		}
	}

	if flag.DefaultRule != nil {
		if wideLiteral(flag.DefaultRule.GetQuery()) {
			return fmt.Sprintf("%s%sthe default rule", WideNumberRefusalPrefix, where)
		}
	}

	if flag.Scheduled != nil {
		for i := range *flag.Scheduled {
			if reason := wideNumberRefusal(&(*flag.Scheduled)[i].InternalFlag, "a scheduled step: "); reason != "" {
				return reason
			}
		}
	}

	return ""
}

// wideVariation returns the reason for the first variation (in name order) whose value is an integer outside the
// 32-bit range.
func wideVariation(flag *InternalFlag, where string) string {
	if flag.Variations == nil {
		return ""
	}

	var (
		first string
		found bool
	)

	for name, value := range *flag.Variations {
		if value != nil && wideValue(*value) && (!found || name < first) {
			first, found = name, true
		}
	}

	if !found {
		return ""
	}

	return fmt.Sprintf("%s%svariation %q", WideNumberRefusalPrefix, where, first)
}

// wideValue tells whether the value of a variation is an integer outside the 32-bit range.
func wideValue(value any) bool {
	switch number := value.(type) {
	case int:
		return int64(number) < minInt32 || int64(number) > maxInt32
	case int8, int16, int32, uint8, uint16:
		return false
	case int64:
		return number < minInt32 || number > maxInt32
	case uint:
		return uint64(number) > maxInt32
	case uint32:
		return uint64(number) > maxInt32
	case uint64:
		return number > maxInt32
	case float32:
		return wideFloat(float64(number))
	case float64:
		return wideFloat(number)
	}

	return false
}

// wideFloat tells whether the float is an integer outside the 32-bit range; a float with a fraction agrees with the
// relay, and so does one that is not a number.
func wideFloat(number float64) bool {
	if math.IsNaN(number) {
		return false
	}

	if math.IsInf(number, 0) {
		return true
	}

	return number == math.Trunc(number) && (number < minInt32 || number > maxInt32)
}

// wideNumberText tells whether the text of a number is an integer outside the 32-bit range.
func wideNumberText(text string) bool {
	number, err := strconv.ParseFloat(text, 64)
	if err != nil {
		// a range error still returns the infinity: a number too large for a float is wide
		return math.IsInf(number, 0)
	}

	return wideFloat(number)
}

// wideLiteral tells whether a query holds a number literal that is an integer outside the 32-bit range. A rule in
// the JSON Logic form is scanned for the numbers outside its quoted text; any other rule is read with the lexer of
// the rule grammar ([parser.NumberLiterals]), so that the digits of an attribute name or of a version literal are no
// number: a version part is read as a 64-bit number by every client, whatever its build.
func wideLiteral(query string) bool {
	if query == "" || !mightHaveWideLiteral(query) {
		return false
	}

	if queryFormatOf(query) == NikunjyQueryFormat {
		return slices.ContainsFunc(parser.NumberLiterals(query), wideNumberText)
	}

	return wideJSONLogicLiteral(query)
}

// mightHaveWideLiteral reports whether query can possibly contain an integer literal outside the 32-bit range:
// at least minWideDigits consecutive ASCII digits, or an exponent literal (a digit followed by e/E, an optional sign
// and a digit). It is a zero-allocation pre-check that avoids lexing queries that hold only small numbers or strings.
func mightHaveWideLiteral(query string) bool {
	digits := 0

	for i := range len(query) {
		char := query[i]
		if isDigit(char) {
			digits++
			if digits >= minWideDigits {
				return true
			}

			continue
		}

		if digits > 0 && (char == 'e' || char == 'E') {
			next := i + 1
			if next < len(query) && (query[next] == '+' || query[next] == '-') {
				next++
			}

			if next < len(query) && isDigit(query[next]) {
				return true
			}
		}

		digits = 0
	}

	return false
}

// wideJSONLogicLiteral tells whether a JSON Logic query holds a number literal outside the 32-bit range; the text
// in quotes (a string or a key) is skipped.
func wideJSONLogicLiteral(query string) bool {
	for i := 0; i < len(query); {
		char := query[i]

		switch {
		case char == '"':
			i = skipQuoted(query, i)
		case isDigit(char) || (char == '-' && i+1 < len(query) && isDigit(query[i+1])):
			end := scanNumber(query, i)

			if wideNumberText(query[i:end]) {
				return true
			}

			i = end
		default:
			i++
		}
	}

	return false
}

func skipQuoted(query string, start int) int {
	for i := start + 1; i < len(query); i++ {
		switch query[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}

	return len(query)
}

// scanNumber returns the end of the number literal that starts at start (an optional sign, digits, an optional
// fraction and an optional exponent).
func scanNumber(query string, start int) int {
	end := start
	if query[end] == '-' {
		end++
	}

	end = scanDigits(query, end)

	if end+1 < len(query) && query[end] == '.' && isDigit(query[end+1]) {
		end = scanDigits(query, end+1)
	}

	return scanExponent(query, end)
}

// scanDigits returns the index after the digits that start at from.
func scanDigits(query string, from int) int {
	for from < len(query) && isDigit(query[from]) {
		from++
	}

	return from
}

// scanExponent returns the end of the exponent (e, an optional sign, digits) that starts at from, or from when there
// is none.
func scanExponent(query string, from int) int {
	if from >= len(query) || (query[from] != 'e' && query[from] != 'E') {
		return from
	}

	digits := from + 1
	if digits < len(query) && (query[digits] == '+' || query[digits] == '-') {
		digits++
	}

	if digits >= len(query) || !isDigit(query[digits]) {
		return from
	}

	return scanDigits(query, digits)
}

func isDigit(char byte) bool { return char >= '0' && char <= '9' }
