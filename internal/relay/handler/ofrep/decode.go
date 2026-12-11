package ofrep

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	// Size of initial context map to fit within one SwissMap group (max load 7).
	ofrepContextInitialCap = 4
	trueLiteralLen         = len("true")
	falseLiteralLen        = len("false")
	nullLiteralLen         = len("null")
	maxFastNumberLen       = 15
	asciiControlLimit      = 0x20
	decimalBits            = 64
)

// bindOFREPRequest reads and decodes the body of a request. It returns the request by value: the fast path builds it
// with no heap block of its own, only the fallback decoder needs an addressable one.
func bindOFREPRequest(w http.ResponseWriter, r *http.Request) (model.OFREPEvalFlagRequest, error) {
	if r.ContentLength == 0 {
		return model.OFREPEvalFlagRequest{}, nil
	}

	data, err := readOFREPBody(w, r)
	if err != nil {
		return model.OFREPEvalFlagRequest{}, err
	}

	return decodeOFREPRequest(data)
}

func readOFREPBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	if r.ContentLength > MaxBodyBytes {
		return nil, fmt.Errorf("%w: %d bytes, the limit is %d", ErrBodyTooLarge, r.ContentLength, MaxBodyBytes)
	}

	if !helper.IsJSON(r.Header.Get(protocol.HeaderContentType)) {
		return nil, fmt.Errorf(
			"%w",
			helper.NewHTTPError(http.StatusUnsupportedMediaType, http.StatusText(http.StatusUnsupportedMediaType)),
		)
	}

	if r.ContentLength < 0 {
		boundedio.LimitBody(w, r, MaxBodyBytes)
	}

	data, err := boundedio.ReadSized(r.Body, r.ContentLength, MaxBodyBytes)
	if err != nil {
		if boundedio.TooLarge(err) {
			return nil, fmt.Errorf("%w: the limit is %d", ErrBodyTooLarge, MaxBodyBytes)
		}

		var sc interface{ StatusCode() int }
		if errors.As(err, &sc) {
			return nil, fmt.Errorf("%w", err)
		}

		return nil, fmt.Errorf("%w", helper.WrapHTTPError(http.StatusBadRequest, err))
	}

	return data, nil
}

// decodeOFREPRequest fast-paths plain flat {"context":{...}} bodies with unescaped ASCII keys and flat scalar values,
// falling back to [helper.DecodeJSON] on any escape, non-ASCII byte, nested container, or syntax irregularity.
func decodeOFREPRequest(data []byte) (model.OFREPEvalFlagRequest, error) {
	if ctx, ok := parseFlatOFREPContext(data); ok {
		return model.OFREPEvalFlagRequest{Context: ctx}, nil
	}

	var decoded model.OFREPEvalFlagRequest

	err := helper.DecodeJSON(data, &decoded)
	if err != nil {
		return model.OFREPEvalFlagRequest{}, fmt.Errorf("%w", err)
	}

	return decoded, nil
}

func parseFlatOFREPContext(data []byte) (map[string]any, bool) {
	pos, ok := parseOFREPEnvelopeHeader(data)
	if !ok {
		return nil, false
	}

	ctx := make(map[string]any, ofrepContextInitialCap)

	if pos < len(data) && data[pos] == '}' {
		pos = skipJSONSpace(data, pos+1)

		return finishOFREPObject(data, pos, ctx)
	}

	return parseOFREPContextEntries(data, pos, ctx)
}

func parseOFREPEnvelopeHeader(data []byte) (int, bool) {
	pos := skipJSONSpace(data, 0)
	if pos >= len(data) || data[pos] != '{' {
		return 0, false
	}

	pos = skipJSONSpace(data, pos+1)
	if pos >= len(data) || data[pos] == '}' {
		return 0, false
	}

	key, next, ok := scanPlainJSONString(data, pos)
	if !ok || key != "context" {
		return 0, false
	}

	pos = skipJSONSpace(data, next)
	if pos >= len(data) || data[pos] != ':' {
		return 0, false
	}

	pos = skipJSONSpace(data, pos+1)
	if pos >= len(data) || data[pos] != '{' {
		return 0, false
	}

	return skipJSONSpace(data, pos+1), true
}

func parseOFREPContextEntries(data []byte, pos int, ctx map[string]any) (map[string]any, bool) {
	for pos < len(data) {
		attrKey, afterKey, keyOK := scanPlainJSONString(data, pos)
		if !keyOK {
			return nil, false
		}

		pos = skipJSONSpace(data, afterKey)
		if pos >= len(data) || data[pos] != ':' {
			return nil, false
		}

		pos = skipJSONSpace(data, pos+1)

		val, afterVal, valOK := scanFlatJSONValue(data, pos)
		if !valOK {
			return nil, false
		}

		// Duplicate keys (especially across mismatched JSON types) must follow jsonv2's Lenient decoder semantics.
		if _, dup := ctx[attrKey]; dup {
			return nil, false
		}

		ctx[attrKey] = val

		pos = skipJSONSpace(data, afterVal)
		if pos >= len(data) {
			return nil, false
		}

		if data[pos] == ',' {
			pos = skipJSONSpace(data, pos+1)
			if pos >= len(data) || data[pos] == '}' {
				return nil, false
			}

			continue
		}

		if data[pos] == '}' {
			pos = skipJSONSpace(data, pos+1)

			return finishOFREPObject(data, pos, ctx)
		}

		return nil, false
	}

	return nil, false
}

func finishOFREPObject(data []byte, pos int, ctx map[string]any) (map[string]any, bool) {
	if pos >= len(data) || data[pos] != '}' {
		return nil, false
	}

	pos = skipJSONSpace(data, pos+1)
	if pos != len(data) {
		return nil, false
	}

	return ctx, true
}

func skipJSONSpace(data []byte, pos int) int {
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

func scanPlainJSONString(data []byte, pos int) (string, int, bool) {
	if pos >= len(data) || data[pos] != '"' {
		return "", 0, false
	}

	start := pos + 1
	for i := start; i < len(data); i++ {
		b := data[i]
		if b == '"' {
			raw := data[start:i]
			if string(raw) == "targetingKey" {
				return "targetingKey", i + 1, true
			}

			return string(raw), i + 1, true
		}

		if b < asciiControlLimit || b == '\\' || b >= utf8.RuneSelf {
			return "", 0, false
		}
	}

	return "", 0, false
}

func scanFlatJSONValue(data []byte, pos int) (any, int, bool) {
	if pos >= len(data) {
		return nil, 0, false
	}

	switch data[pos] {
	case '"':
		return scanPlainJSONString(data, pos)
	case 't':
		if pos+trueLiteralLen <= len(data) && string(data[pos:pos+trueLiteralLen]) == "true" {
			return true, pos + trueLiteralLen, true
		}

		return nil, 0, false
	case 'f':
		if pos+falseLiteralLen <= len(data) && string(data[pos:pos+falseLiteralLen]) == "false" {
			return false, pos + falseLiteralLen, true
		}

		return nil, 0, false
	case 'n':
		if pos+nullLiteralLen <= len(data) && string(data[pos:pos+nullLiteralLen]) == "null" {
			return nil, pos + nullLiteralLen, true
		}

		return nil, 0, false
	default:
		return scanPlainJSONNumber(data, pos)
	}
}

func scanPlainJSONNumber(data []byte, pos int) (any, int, bool) {
	start := pos
	if data[pos] == '-' {
		pos++
		if pos >= len(data) {
			return nil, 0, false
		}
	}

	var ok bool

	pos, ok = scanJSONIntPart(data, pos)
	if !ok {
		return nil, 0, false
	}

	if pos < len(data) && data[pos] == '.' {
		pos, ok = scanJSONFracPart(data, pos+1)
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

func scanJSONIntPart(data []byte, pos int) (int, bool) {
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

func scanJSONFracPart(data []byte, pos int) (int, bool) {
	if pos >= len(data) || data[pos] < '0' || data[pos] > '9' {
		return 0, false
	}

	for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
		pos++
	}

	return pos, true
}
