package ofrepctx

import (
	"strconv"
	"unicode/utf8"
)

const (
	// maxDepth bounds the nesting that Parse follows; a deeper body goes to the standard decoder.
	maxDepth = 32
	// listInitialCap is the capacity of a list at first: lists of a context are short, and one block of four holds them.
	listInitialCap = 4
	// maxPresize bounds the capacity that a count of separators asks of the top-level map.
	maxPresize = 64

	// quotedContextKey is the name of the member that Parse reads, as it is written in the body.
	quotedContextKey = `"context"`
	trueLiteral      = "true"
	falseLiteral     = "false"
	nullLiteral      = "null"
	targetingKey     = "targetingKey"
	maxFastNumberLen = 15
	asciiControl     = 0x20
	decimalBits      = 64
)

// Parse reads data as {"context":{...}} and returns the context. The second result is false when the body is not one
// that Parse answers for; see the package comment. The strings of the result are copies: nothing keeps data.
func Parse(data []byte) (map[string]any, bool) {
	pos := skipSpace(data, 0)
	if pos >= len(data) || data[pos] != '{' {
		return nil, false
	}

	pos = skipSpace(data, pos+1)

	// the name is matched in the body, not read: no string is made for it
	if len(data)-pos < len(quotedContextKey) || string(data[pos:pos+len(quotedContextKey)]) != quotedContextKey {
		return nil, false
	}

	pos = skipSpace(data, pos+len(quotedContextKey))
	if pos >= len(data) || data[pos] != ':' {
		return nil, false
	}

	pos = skipSpace(data, pos+1)
	if pos >= len(data) || data[pos] != '{' {
		return nil, false
	}

	// the separators of the body count the entries of the context at most: a map of that size does not grow
	ctx, pos, ok := object(data, pos, presize(data, pos), 1)
	if !ok {
		return nil, false
	}

	pos = skipSpace(data, pos)
	if pos >= len(data) || data[pos] != '}' {
		return nil, false
	}

	if skipSpace(data, pos+1) != len(data) {
		return nil, false
	}

	return ctx, true
}

// presize counts the members of the context object that starts at data[pos] ('{') by the commas that are neither in
// a string nor in a nested object or list, and stops at maxPresize. The count is a hint for the capacity of the map,
// so a malformed body only gives a wrong hint, and the scan reads each byte once.
func presize(data []byte, pos int) int {
	members, depth := 1, 0

	for i := pos + 1; i < len(data) && members < maxPresize; i++ {
		switch data[i] {
		case '"':
			i = endOfString(data, i)
		case '{', '[':
			depth++
		case '}', ']':
			if depth == 0 {
				return members
			}

			depth--
		case ',':
			if depth == 0 {
				members++
			}
		}
	}

	return members
}

// endOfString is the index of the quote that closes the string whose opening quote is data[open], or len(data).
func endOfString(data []byte, open int) int {
	for i := open + 1; i < len(data); i++ {
		switch data[i] {
		case '\\':
			i++
		case '"':
			return i
		}
	}

	return len(data)
}

// object reads the object that starts at data[pos] ('{').
func object(data []byte, pos, size, depth int) (map[string]any, int, bool) {
	if depth > maxDepth {
		return nil, 0, false
	}

	out := make(map[string]any, size)

	pos = skipSpace(data, pos+1)
	if pos < len(data) && data[pos] == '}' {
		return out, pos + 1, true
	}

	for {
		member, next, ok := entry(data, pos, depth)
		if !ok {
			return nil, 0, false
		}

		// a duplicate name is the standard decoder's to read: the store does not grow for a name that is held
		held := len(out)

		out[member.key] = member.val

		if len(out) == held {
			return nil, 0, false
		}

		pos = skipSpace(data, next)
		if pos >= len(data) {
			return nil, 0, false
		}

		switch data[pos] {
		case ',':
			pos = skipSpace(data, pos+1)
		case '}':
			return out, pos + 1, true
		default:
			return nil, 0, false
		}
	}
}

// member is a name and a value of an object.
type member struct {
	val any
	key string
}

// entry reads the name, the colon and the value of one member of an object.
func entry(data []byte, pos, depth int) (member, int, bool) {
	key, afterKey, ok := plainString(data, pos)
	if !ok {
		return member{}, 0, false
	}

	pos = skipSpace(data, afterKey)
	if pos >= len(data) || data[pos] != ':' {
		return member{}, 0, false
	}

	val, next, ok := value(data, skipSpace(data, pos+1), depth)
	if !ok {
		return member{}, 0, false
	}

	return member{key: key, val: val}, next, true
}

// list reads the array that starts at data[pos] ('[').
func list(data []byte, pos, depth int) ([]any, int, bool) {
	if depth > maxDepth {
		return nil, 0, false
	}

	out := make([]any, 0, listInitialCap)

	pos = skipSpace(data, pos+1)
	if pos < len(data) && data[pos] == ']' {
		return out, pos + 1, true
	}

	for {
		var (
			val any
			ok  bool
		)

		val, pos, ok = value(data, pos, depth)
		if !ok {
			return nil, 0, false
		}

		out = append(out, val)

		pos = skipSpace(data, pos)
		if pos >= len(data) {
			return nil, 0, false
		}

		switch data[pos] {
		case ',':
			pos = skipSpace(data, pos+1)
		case ']':
			return out, pos + 1, true
		default:
			return nil, 0, false
		}
	}
}

func value(data []byte, pos, depth int) (any, int, bool) {
	if pos >= len(data) {
		return nil, 0, false
	}

	switch data[pos] {
	case '"':
		return plainString(data, pos)
	case '{':
		return object(data, pos, 0, depth+1)
	case '[':
		return list(data, pos, depth+1)
	case 't':
		return literal(data, pos, trueLiteral, true)
	case 'f':
		return literal(data, pos, falseLiteral, false)
	case 'n':
		return literal(data, pos, nullLiteral, nil)
	default:
		return number(data, pos)
	}
}

func literal(data []byte, pos int, word string, val any) (any, int, bool) {
	if pos+len(word) <= len(data) && string(data[pos:pos+len(word)]) == word {
		return val, pos + len(word), true
	}

	return nil, 0, false
}

func skipSpace(data []byte, pos int) int {
	for pos < len(data) {
		switch data[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}

	return pos
}

// plainString reads a string of printable ASCII without escapes: the one kind whose text is its bytes.
func plainString(data []byte, pos int) (string, int, bool) {
	if pos >= len(data) || data[pos] != '"' {
		return "", 0, false
	}

	start := pos + 1
	for i := start; i < len(data); i++ {
		b := data[i]
		if b == '"' {
			if string(data[start:i]) == targetingKey {
				return targetingKey, i + 1, true
			}

			return string(data[start:i]), i + 1, true
		}

		if b < asciiControl || b == '\\' || b >= utf8.RuneSelf {
			return "", 0, false
		}
	}

	return "", 0, false
}

// number reads an integer or decimal of at most 15 characters, without an exponent.
func number(data []byte, pos int) (any, int, bool) {
	start := pos
	if data[pos] == '-' {
		pos++
		if pos >= len(data) {
			return nil, 0, false
		}
	}

	var ok bool

	pos, ok = intPart(data, pos)
	if !ok {
		return nil, 0, false
	}

	if pos < len(data) && data[pos] == '.' {
		pos, ok = fracPart(data, pos+1)
		if !ok {
			return nil, 0, false
		}
	}

	if pos < len(data) && (data[pos] == 'e' || data[pos] == 'E') {
		return nil, 0, false
	}

	if pos-start > maxFastNumberLen {
		return nil, 0, false
	}

	val, err := strconv.ParseFloat(string(data[start:pos]), decimalBits)
	if err != nil {
		return nil, 0, false
	}

	return val, pos, true
}

func intPart(data []byte, pos int) (int, bool) {
	switch {
	case data[pos] == '0':
		pos++
		if pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
			return 0, false
		}

		return pos, true
	case data[pos] >= '1' && data[pos] <= '9':
		for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
			pos++
		}

		return pos, true
	default:
		return 0, false
	}
}

func fracPart(data []byte, pos int) (int, bool) {
	if pos >= len(data) || data[pos] < '0' || data[pos] > '9' {
		return 0, false
	}

	for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
		pos++
	}

	return pos, true
}
