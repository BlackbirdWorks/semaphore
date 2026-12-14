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
func Unmarshal(data []byte, out any) (err error) {
	defer recoverTo(&err)

	err = yaml.Unmarshal(data, out)
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

// Decode is dec.Decode(out) that gives a panic of the library as [ErrPanic]. io.EOF and the other errors of the
// decoder stay matchable with errors.Is.
func Decode(dec *yaml.Decoder, out any) (err error) {
	defer recoverTo(&err)

	err = dec.Decode(out)
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

func recoverTo(err *error) {
	if recover() != nil {
		*err = ErrPanic
	}
}
