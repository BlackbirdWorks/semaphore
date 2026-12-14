package yamlsafe

import (
	"errors"
	"fmt"

	"gopkg.in/yaml.v3"
)

// ErrPanic is the failure of a document that made the YAML reader panic. The text of the panic is not kept: it can
// carry a piece of the document.
var ErrPanic = errors.New("the YAML reader failed on this document")

// Unmarshal is yaml.Unmarshal that gives a panic of the library as [ErrPanic].
func Unmarshal(data []byte, out any) error {
	return guard(func() error { return yaml.Unmarshal(data, out) })
}

// Decode is dec.Decode(out) that gives a panic of the library as [ErrPanic]. [io.EOF] and the other errors of the
// decoder stay matchable with [errors.Is].
func Decode(dec *yaml.Decoder, out any) error {
	return guard(func() error { return dec.Decode(out) })
}

func guard(read func() error) error {
	var result error

	func() {
		defer func() {
			if recover() != nil {
				result = ErrPanic
			}
		}()

		result = read()
	}()

	if result == nil || errors.Is(result, ErrPanic) {
		return result
	}

	return fmt.Errorf("%w", result)
}
