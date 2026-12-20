package flagdef

import (
	"fmt"
	"math"
	"slices"
	"strconv"
)

// A client that evaluates in a 32-bit process (the WebAssembly module of the in-process providers is built for a
// 32-bit target) reads an integer above 2^31-1 or below -2^31 wrongly: the variation wraps, and a comparison with such
// a literal can miss. Floats that are not integers agree with the relay. The route cannot tell the width of the
// client, so a flag with such a number is not served to any in-process client (see [InternalFlag.WideNumberRefusal]).
const (
	minInt32 = math.MinInt32
	maxInt32 = math.MaxInt32
)

// WideNumberRefusalPrefix starts the reason of a flag that is refused for a number outside the 32-bit range.
const WideNumberRefusalPrefix = "the flag holds an integer outside the 32-bit range (-2147483648 to 2147483647), " +
	"which an in-process client built for 32 bits reads wrongly; evaluate it on the relay: "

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
			if literal := wideLiteral((*flag.Rules)[i].GetQuery()); literal != "" {
				return fmt.Sprintf("%s%srule %d holds the number %s", WideNumberRefusalPrefix, where, i, literal)
			}
		}
	}

	if flag.DefaultRule != nil {
		if literal := wideLiteral(flag.DefaultRule.GetQuery()); literal != "" {
			return fmt.Sprintf("%s%sthe default rule holds the number %s", WideNumberRefusalPrefix, where, literal)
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

	names := make([]string, 0, len(*flag.Variations))
	for name := range *flag.Variations {
		names = append(names, name)
	}

	slices.Sort(names)

	for _, name := range names {
		value := (*flag.Variations)[name]
		if value != nil && wideValue(*value) {
			return fmt.Sprintf("%s%svariation %q is %s", WideNumberRefusalPrefix, where, name, numberText(*value))
		}
	}

	return ""
}

// numberText is the number as the reason shows it: a float with no fraction is written in digits (1.5e10 is
// 15000000000), as the wire form writes it.
func numberText(value any) string {
	switch number := value.(type) {
	case float32:
		return strconv.FormatFloat(float64(number), 'f', -1, 32)
	case float64:
		return strconv.FormatFloat(number, 'f', -1, 64)
	}

	return fmt.Sprint(value)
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

// wideLiteral returns the first number literal of the query (as written) that is an integer outside the 32-bit
// range, or an empty string. Text in quotes (a string literal or a key of a JSON Logic query) and the names of
// attributes are skipped; the scan reads the nikunjy and the JSON Logic form alike.
func wideLiteral(query string) string {
	for i := 0; i < len(query); {
		char := query[i]

		switch {
		case char == '\'' || char == '"':
			i = skipQuoted(query, i)
		case isNameStart(char):
			i = skipName(query, i)
		case isDigit(char) || (char == '-' && i+1 < len(query) && isDigit(query[i+1])):
			end := scanNumber(query, i)

			if wideNumberText(query[i:end]) {
				return query[i:end]
			}

			i = end
		default:
			i++
		}
	}

	return ""
}

func skipQuoted(query string, start int) int {
	quote := query[start]

	for i := start + 1; i < len(query); i++ {
		switch query[i] {
		case '\\':
			i++
		case quote:
			return i + 1
		}
	}

	return len(query)
}

func skipName(query string, start int) int {
	i := start
	for i < len(query) && (isNameStart(query[i]) || isDigit(query[i]) || query[i] == '.') {
		i++
	}

	return i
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

func isNameStart(char byte) bool {
	return char == '_' || (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z')
}
