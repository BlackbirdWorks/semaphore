package jsonkit

import (
	"encoding/json/jsontext"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"
)

const (
	hexDigits = "0123456789abcdef"

	decimalBase    = 10
	float64Bits    = 64
	float32Bits    = 32
	expTailLen     = 4
	maxAppendDepth = 32
	minExpLarge    = 1e21
	minExpSmall    = 1e-6

	// Estimation constants for pre-sizing output slices before appending JSON.
	approxNumberBytes  = 12
	approxComplexBytes = 20
	approxBoolBytes    = 5
	mapBaseBytes       = 14
	mapEntryOverhead   = 4
	quotedStrOverhead  = 2
)

// AppendString appends the JSON-encoded form of str matching [Wire] to dst without allocating.
func AppendString(dst []byte, str string) []byte {
	dst = append(dst, '"')
	start := 0

	for idx := 0; idx < len(str); {
		octet := str[idx]
		if octet < utf8.RuneSelf {
			if isSafeASCII(octet) {
				idx++

				continue
			}

			dst = append(dst, str[start:idx]...)
			dst = appendEscapedASCII(dst, octet)
			idx++
			start = idx

			continue
		}

		runeVal, size := utf8.DecodeRuneInString(str[idx:])
		if runeVal == utf8.RuneError && size == 1 {
			dst = append(dst, str[start:idx]...)
			dst = append(dst, "\ufffd"...)
			idx++
			start = idx

			continue
		}

		if runeVal == '\u2028' || runeVal == '\u2029' {
			dst = append(dst, str[start:idx]...)
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[runeVal&0xf])
			idx += size
			start = idx

			continue
		}

		idx += size
	}

	dst = append(dst, str[start:]...)

	return append(dst, '"')
}

func isSafeASCII(octet byte) bool {
	return octet >= 0x20 && octet <= 0x7f && octet != '"' && octet != '\\' &&
		octet != '<' && octet != '>' && octet != '&'
}

func appendEscapedASCII(dst []byte, octet byte) []byte {
	switch octet {
	case '"':
		return append(dst, `\"`...)
	case '\\':
		return append(dst, `\\`...)
	case '\b':
		return append(dst, `\b`...)
	case '\f':
		return append(dst, `\f`...)
	case '\n':
		return append(dst, `\n`...)
	case '\r':
		return append(dst, `\r`...)
	case '\t':
		return append(dst, `\t`...)
	default:
		return append(dst, '\\', 'u', '0', '0', hexDigits[octet>>4], hexDigits[octet&0x0f])
	}
}

// AppendValue appends the JSON-encoded form of value matching [Wire] to dst, avoiding reflection for common primitive
// and map/slice types.
func AppendValue(dst []byte, value any) ([]byte, error) {
	return appendValueDepth(dst, value, 0)
}

func appendValueDepth(dst []byte, value any, depth int) ([]byte, error) {
	if depth >= maxAppendDepth {
		encoded, err := Marshal(value)
		if err != nil {
			return nil, err
		}

		return append(dst, encoded...), nil
	}

	switch val := value.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		return strconv.AppendBool(dst, val), nil
	case string:
		return AppendString(dst, val), nil
	case Number:
		return appendJSONNumber(dst, val)
	case map[string]any:
		return appendMapDepth(dst, val, depth)
	case []any:
		return appendSliceDepth(dst, val, depth)
	default:
		if appended, handled := appendScalarNumber(dst, value); handled {
			return appended, nil
		}
	}

	encoded, err := Marshal(value)
	if err != nil {
		return nil, err
	}

	return append(dst, encoded...), nil
}

func appendJSONNumber(dst []byte, num Number) ([]byte, error) {
	if num == "" {
		return append(dst, '0'), nil
	}

	if !isJSONSpace(num[0]) && !isJSONSpace(num[len(num)-1]) &&
		jsontext.Value(num).Kind() == jsontext.KindNumber && jsontext.Value(num).IsValid() {
		return append(dst, num...), nil
	}

	encoded, err := Marshal(num)
	if err != nil {
		return nil, err
	}

	return append(dst, encoded...), nil
}

func isJSONSpace(octet byte) bool {
	return octet == ' ' || octet == '\t' || octet == '\r' || octet == '\n'
}

func appendScalarNumber(dst []byte, value any) ([]byte, bool) {
	switch val := value.(type) {
	case int:
		return strconv.AppendInt(dst, int64(val), decimalBase), true
	case int64:
		return strconv.AppendInt(dst, val, decimalBase), true
	case int32:
		return strconv.AppendInt(dst, int64(val), decimalBase), true
	case uint:
		return strconv.AppendUint(dst, uint64(val), decimalBase), true
	case uint64:
		return strconv.AppendUint(dst, val, decimalBase), true
	case uint32:
		return strconv.AppendUint(dst, uint64(val), decimalBase), true
	case float64:
		if !math.IsNaN(val) && !math.IsInf(val, 0) {
			return appendFloat(dst, val, float64Bits), true
		}
	case float32:
		if !math.IsNaN(float64(val)) && !math.IsInf(float64(val), 0) {
			return appendFloat(dst, float64(val), float32Bits), true
		}
	}

	return nil, false
}

// appendFloat formats a finite float matching encoding/json/v2 output.
func appendFloat(dst []byte, num float64, bitSize int) []byte {
	abs := math.Abs(num)
	fmtByte := byte('f')
	useExp := false

	if abs != 0 {
		if bitSize == float32Bits {
			useExp = float32(abs) < minExpSmall || float32(abs) >= minExpLarge
		} else {
			useExp = abs < minExpSmall || abs >= minExpLarge
		}
	}

	if useExp {
		fmtByte = 'e'
	}

	buf := strconv.AppendFloat(dst, num, fmtByte, -1, bitSize)
	if fmtByte == 'e' {
		// encoding/json/v2 omits the leading zero on single-digit exponents (1e-7 rather than 1e-07).
		bufLen := len(buf)
		if bufLen >= expTailLen && (buf[bufLen-3] == '+' || buf[bufLen-3] == '-') && buf[bufLen-2] == '0' {
			buf[bufLen-2] = buf[bufLen-1]
			buf = buf[:bufLen-1]
		}
	}

	return buf
}

// AppendMap appends a JSON object for entries with keys sorted lexicographically, matching [Wire]. A nil map writes
// "null".
func AppendMap(dst []byte, entries map[string]any) ([]byte, error) {
	return appendMapDepth(dst, entries, 0)
}

func appendMapDepth(dst []byte, entries map[string]any, depth int) ([]byte, error) {
	if entries == nil {
		return append(dst, "null"...), nil
	}

	if depth >= maxAppendDepth {
		encoded, err := Marshal(entries)
		if err != nil {
			return nil, err
		}

		return append(dst, encoded...), nil
	}

	entryCount := len(entries)
	if entryCount == 0 {
		return append(dst, "{}"...), nil
	}

	if entryCount == 1 {
		for key, val := range entries {
			dst = append(dst, '{')
			dst = AppendString(dst, key)
			dst = append(dst, ':')

			var err error

			dst, err = appendValueDepth(dst, val, depth+1)
			if err != nil {
				return nil, err
			}

			return append(dst, '}'), nil
		}
	}

	var stackKeys [8]string

	keys := stackKeys[:0]
	if entryCount > len(stackKeys) {
		keys = make([]string, 0, entryCount)
	}

	for key := range entries {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	dst = append(dst, '{')

	for idx, key := range keys {
		if idx > 0 {
			dst = append(dst, ',')
		}

		dst = AppendString(dst, key)
		dst = append(dst, ':')

		var err error

		dst, err = appendValueDepth(dst, entries[key], depth+1)
		if err != nil {
			return nil, err
		}
	}

	return append(dst, '}'), nil
}

// AppendSlice appends a JSON array for items matching [Wire]. A nil slice writes "null".
func AppendSlice(dst []byte, items []any) ([]byte, error) {
	return appendSliceDepth(dst, items, 0)
}

func appendSliceDepth(dst []byte, items []any, depth int) ([]byte, error) {
	if items == nil {
		return append(dst, "null"...), nil
	}

	if depth >= maxAppendDepth {
		encoded, err := Marshal(items)
		if err != nil {
			return nil, err
		}

		return append(dst, encoded...), nil
	}

	if len(items) == 0 {
		return append(dst, "[]"...), nil
	}

	dst = append(dst, '[')

	for idx, elem := range items {
		if idx > 0 {
			dst = append(dst, ',')
		}

		var err error

		dst, err = appendValueDepth(dst, elem, depth+1)
		if err != nil {
			return nil, err
		}
	}

	return append(dst, ']'), nil
}

// EstimateValueBytes returns an approximate encoded JSON byte count for value to help pre-size destination buffers.
func EstimateValueBytes(value any) int {
	switch val := value.(type) {
	case nil:
		return approxBoolBytes
	case string:
		return len(val) + quotedStrOverhead
	case bool:
		return approxBoolBytes
	case int, int64, int32, uint, uint64, uint32, float64, float32:
		return approxNumberBytes
	default:
		return approxComplexBytes
	}
}

// EstimateMapBytes returns an approximate encoded JSON byte count for a flat metadata-style map, including the object
// braces and typical key/value separators.
func EstimateMapBytes(entries map[string]any) int {
	if len(entries) == 0 {
		return 0
	}

	size := mapBaseBytes + len(entries)*mapEntryOverhead
	for key, val := range entries {
		size += len(key) + EstimateValueBytes(val)
	}

	return size
}
