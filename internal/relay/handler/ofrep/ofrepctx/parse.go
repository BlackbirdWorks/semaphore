package ofrepctx

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// maxSingleCopy is the size up to which Parse copies the body once. The strings of the context share that copy,
	// so a context that is kept holds at most this much for them.
	maxSingleCopy = 1024
	// maxDepth bounds the nesting that Parse follows; a deeper body goes to the standard decoder.
	maxDepth = 32
	// maxWholeDepth is the deepest container whose whole numbers are ints: the conversion of the relay (see
	// evalcore.ConvertEvaluationCtxFromRequest) stops after 16 levels below the context, and a number below that stays
	// a float64.
	maxWholeDepth = 17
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
//
// A small body is copied once, and the keys and strings of the result are cut from that copy: one allocation in
// place of one for each of them. A large body is copied one string at a time, so that a context that is kept does not
// hold the body.
func Parse(data []byte) (map[string]any, bool) {
	r := reader{data: string(data), share: len(data) <= maxSingleCopy}

	return r.parse()
}

// reader is the body that is read. When share is set its strings are cut from data as they are, else each is copied.
type reader struct {
	data  string
	share bool
}

// parse is [Parse] on a body that is a string.
func (r reader) parse() (map[string]any, bool) {
	pos := r.skipSpace(0)
	if pos >= len(r.data) || r.data[pos] != '{' {
		return nil, false
	}

	pos = r.skipSpace(pos + 1)

	// the name is matched in the body, not read: no string is made for it
	if len(r.data)-pos < len(quotedContextKey) || r.data[pos:pos+len(quotedContextKey)] != quotedContextKey {
		return nil, false
	}

	pos = r.skipSpace(pos + len(quotedContextKey))
	if pos >= len(r.data) || r.data[pos] != ':' {
		return nil, false
	}

	pos = r.skipSpace(pos + 1)
	if pos >= len(r.data) || r.data[pos] != '{' {
		return nil, false
	}

	// the separators of the body count the entries of the context at most: a map of that size does not grow
	ctx, pos, ok := r.object(pos, r.presize(pos), 1)
	if !ok {
		return nil, false
	}

	pos = r.skipSpace(pos)
	if pos >= len(r.data) || r.data[pos] != '}' {
		return nil, false
	}

	if r.skipSpace(pos+1) != len(r.data) {
		return nil, false
	}

	return ctx, true
}

// presize counts the members of the context object that starts at r.data[pos] ('{') by the commas that are neither in
// a string nor in a nested object or list, and stops at maxPresize. The count is a hint for the capacity of the map,
// so a malformed body only gives a wrong hint, and the scan reads each byte once.
func (r reader) presize(pos int) int {
	members, depth := 1, 0

	for i := pos + 1; i < len(r.data) && members < maxPresize; i++ {
		switch r.data[i] {
		case '"':
			i = r.endOfString(i)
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

// endOfString is the index of the quote that closes the string whose opening quote is r.data[open], or len(r.data).
func (r reader) endOfString(open int) int {
	for i := open + 1; i < len(r.data); i++ {
		switch r.data[i] {
		case '\\':
			i++
		case '"':
			return i
		}
	}

	return len(r.data)
}

// object reads the object that starts at r.data[pos] ('{').
func (r reader) object(pos, size, depth int) (map[string]any, int, bool) {
	if depth > maxDepth {
		return nil, 0, false
	}

	out := make(map[string]any, size)

	pos = r.skipSpace(pos + 1)
	if pos < len(r.data) && r.data[pos] == '}' {
		return out, pos + 1, true
	}

	for {
		member, next, ok := r.entry(pos, depth)
		if !ok {
			return nil, 0, false
		}

		// a duplicate name is the standard decoder's to read: the store does not grow for a name that is held
		held := len(out)

		out[member.key] = member.val

		if len(out) == held {
			return nil, 0, false
		}

		pos = r.skipSpace(next)
		if pos >= len(r.data) {
			return nil, 0, false
		}

		switch r.data[pos] {
		case ',':
			pos = r.skipSpace(pos + 1)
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
func (r reader) entry(pos, depth int) (member, int, bool) {
	key, afterKey, ok := r.plainString(pos)
	if !ok {
		return member{}, 0, false
	}

	pos = r.skipSpace(afterKey)
	if pos >= len(r.data) || r.data[pos] != ':' {
		return member{}, 0, false
	}

	val, next, ok := r.value(r.skipSpace(pos+1), depth)
	if !ok {
		return member{}, 0, false
	}

	return member{key: key, val: val}, next, true
}

// list reads the array that starts at r.data[pos] ('[').
func (r reader) list(pos, depth int) ([]any, int, bool) {
	if depth > maxDepth {
		return nil, 0, false
	}

	out := make([]any, 0, listInitialCap)

	pos = r.skipSpace(pos + 1)
	if pos < len(r.data) && r.data[pos] == ']' {
		return out, pos + 1, true
	}

	for {
		var (
			val any
			ok  bool
		)

		val, pos, ok = r.value(pos, depth)
		if !ok {
			return nil, 0, false
		}

		out = append(out, val)

		pos = r.skipSpace(pos)
		if pos >= len(r.data) {
			return nil, 0, false
		}

		switch r.data[pos] {
		case ',':
			pos = r.skipSpace(pos + 1)
		case ']':
			return out, pos + 1, true
		default:
			return nil, 0, false
		}
	}
}

func (r reader) value(pos, depth int) (any, int, bool) {
	if pos >= len(r.data) {
		return nil, 0, false
	}

	switch r.data[pos] {
	case '"':
		return r.plainString(pos)
	case '{':
		return r.object(pos, 0, depth+1)
	case '[':
		return r.list(pos, depth+1)
	case 't':
		return r.literal(pos, trueLiteral, true)
	case 'f':
		return r.literal(pos, falseLiteral, false)
	case 'n':
		return r.literal(pos, nullLiteral, nil)
	default:
		return r.number(pos, depth <= maxWholeDepth)
	}
}

func (r reader) literal(pos int, word string, val any) (any, int, bool) {
	if pos+len(word) <= len(r.data) && r.data[pos:pos+len(word)] == word {
		return val, pos + len(word), true
	}

	return nil, 0, false
}

func (r reader) skipSpace(pos int) int {
	for pos < len(r.data) {
		switch r.data[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}

	return pos
}

// plainString reads a string of printable ASCII without escapes: the one kind whose text is its bytes.
func (r reader) plainString(pos int) (string, int, bool) {
	if pos >= len(r.data) || r.data[pos] != '"' {
		return "", 0, false
	}

	start := pos + 1
	for i := start; i < len(r.data); i++ {
		b := r.data[i]
		if b == '"' {
			if r.data[start:i] == targetingKey {
				return targetingKey, i + 1, true
			}

			if r.share {
				return r.data[start:i], i + 1, true
			}

			return strings.Clone(r.data[start:i]), i + 1, true
		}

		if b < asciiControl || b == '\\' || b >= utf8.RuneSelf {
			return "", 0, false
		}
	}

	return "", 0, false
}

// number reads an integer (as an int) or a decimal (as a float64) of at most 15 characters, without an exponent.
func (r reader) number(pos int, asInt bool) (any, int, bool) {
	start := pos
	if r.data[pos] == '-' {
		pos++
		if pos >= len(r.data) {
			return nil, 0, false
		}
	}

	var ok bool

	pos, ok = r.intPart(pos)
	if !ok {
		return nil, 0, false
	}

	whole := true

	if pos < len(r.data) && r.data[pos] == '.' {
		whole = false

		pos, ok = r.fracPart(pos + 1)
		if !ok {
			return nil, 0, false
		}
	}

	if pos < len(r.data) && (r.data[pos] == 'e' || r.data[pos] == 'E') {
		return nil, 0, false
	}

	if pos-start > maxFastNumberLen {
		return nil, 0, false
	}

	val, ok := numberValue(r.data[start:pos], whole && asInt)
	if !ok {
		return nil, 0, false
	}

	return val, pos, true
}

// numberValue is the value of the text of a number: an int for a whole number when asInt is set, else a float64. A
// whole number is an int as the relay reads it after the decoder (see evalcore.ConvertEvaluationCtxFromRequest): at
// most 15 characters, so it is exact either way, and -0 is 0.
func numberValue(text string, asInt bool) (any, bool) {
	if asInt {
		n, err := strconv.Atoi(text)

		return n, err == nil
	}

	val, err := strconv.ParseFloat(text, decimalBits)

	return val, err == nil
}

func (r reader) intPart(pos int) (int, bool) {
	switch {
	case r.data[pos] == '0':
		pos++
		if pos < len(r.data) && r.data[pos] >= '0' && r.data[pos] <= '9' {
			return 0, false
		}

		return pos, true
	case r.data[pos] >= '1' && r.data[pos] <= '9':
		for pos < len(r.data) && r.data[pos] >= '0' && r.data[pos] <= '9' {
			pos++
		}

		return pos, true
	default:
		return 0, false
	}
}

func (r reader) fracPart(pos int) (int, bool) {
	if pos >= len(r.data) || r.data[pos] < '0' || r.data[pos] > '9' {
		return 0, false
	}

	for pos < len(r.data) && r.data[pos] >= '0' && r.data[pos] <= '9' {
		pos++
	}

	return pos, true
}
