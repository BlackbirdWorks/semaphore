package shared

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// maxPlainDigits is the longest integer that a float64 holds exactly: such a number reads the same through any decoder.
const maxPlainDigits = 15

// FlagDocument returns the JSON document of one flag read from a data store, as the bytes to hand on.
//
// A document that decodes the same whatever the decoder (a valid object, a name once per object, valid UTF-8, no
// number that a decoder may round or reshape) is forwarded in canonical form: it is read twice and no tree is built.
// Any other document (a repeated name, a number like 1.0 or 1e3 or one above 2^53, a text that is not UTF-8, a value
// that is not an object when objectOnly is set) goes the way it always went: it is decoded as a lenient tree and
// written as the wire form, so the bytes handed on decode to the same tree as before and a document that was refused
// is still refused.
func FlagDocument(raw []byte, objectOnly bool) (jsontext.Value, error) {
	if forwardable(raw, objectOnly) {
		// The canonical form (members sorted, no blank, minimal escapes) makes two stores of one document that differ only
		// in layout the same bytes, as the rebuilt form is. It works on a copy: raw stays as the caller holds it.
		document := jsontext.Value(raw).Clone()

		if document.Canonicalize() == nil {
			return document, nil
		}
	}

	var (
		tree any
		err  error
	)

	if objectOnly {
		var object map[string]any

		err = jsonv2.Unmarshal(raw, &object, jsonkit.Lenient())
		tree = object
	} else {
		err = jsonv2.Unmarshal(raw, &tree, jsonkit.Lenient())
	}

	if err != nil {
		return nil, fmt.Errorf("decode flag document: %w", err)
	}

	out, err := jsonv2.Marshal(tree, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encode flag document: %w", err)
	}

	return jsontext.Value(out), nil
}

// forwardable tells whether raw is one strictly valid JSON value that every decoder reads as the same tree.
func forwardable(raw []byte, objectOnly bool) bool {
	decoder := jsontext.NewDecoder(bytes.NewReader(raw))

	if objectOnly && decoder.PeekKind() != '{' {
		return false
	}

	for {
		kind := decoder.PeekKind()
		if kind == 0 {
			return false
		}

		if kind == '0' {
			number, err := decoder.ReadValue()
			if err != nil || !plainInteger(number) {
				return false
			}
		} else {
			_, err := decoder.ReadToken()
			if err != nil {
				return false
			}
		}

		if decoder.StackDepth() == 0 {
			break
		}
	}

	_, err := decoder.ReadToken()

	return errors.Is(err, io.EOF)
}

// plainInteger tells whether number is an integer of at most 15 digits that is not negative zero.
func plainInteger(number jsontext.Value) bool {
	digits := bytes.TrimPrefix(number, []byte("-"))
	if len(digits) == 0 || len(digits) > maxPlainDigits || bytes.Equal(number, []byte("-0")) {
		return false
	}

	for _, c := range digits {
		if c < '0' || c > '9' {
			return false
		}
	}

	return true
}
