package yamlsafe

import (
	"errors"
	"fmt"
	"runtime"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	// maxFrames bounds the frames that are searched for the place of a panic.
	maxFrames = 32
	// skipFrames skips [runtime.Callers] and panicSite.
	skipFrames = 2
)

// ErrPanic is the failure of a document that made the YAML reader (or code it calls, such as an UnmarshalYAML method)
// panic. The error says the TYPE of the panic value and the place of the panic (function, file and line), so a defect
// of our own code is not hidden as a bad file; the text of the value is not kept: it can carry a piece of the
// document.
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

// DecodeNode is node.Decode(out) that gives a panic of the library as [ErrPanic].
func DecodeNode(node *yaml.Node, out any) error {
	return guard(func() error { return node.Decode(out) })
}

func guard(read func() error) error {
	var result error

	func() {
		defer func() {
			if value := recover(); value != nil {
				result = fmt.Errorf("%w: %T at %s", ErrPanic, value, panicSite())
			}
		}()

		result = read()
	}()

	if result == nil || errors.Is(result, ErrPanic) {
		return result
	}

	return result
}

// panicSite is the first frame of the stack of the panic that is not of the runtime, of this package or of the
// re-raise of the YAML library: function, file base and line.
func panicSite() string {
	pcs := make([]uintptr, maxFrames)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(skipFrames, pcs)])

	for {
		frame, more := frames.Next()
		// handleErr is where the YAML library recovers a panic and raises it again: the site is below it
		if !strings.HasPrefix(frame.Function, "runtime.") && !strings.Contains(frame.Function, "yamlsafe.") &&
			!strings.HasSuffix(frame.Function, ".handleErr") {
			file := frame.File[strings.LastIndexByte(frame.File, '/')+1:]

			return fmt.Sprintf("%s (%s:%d)", frame.Function, file, frame.Line)
		}

		if !more {
			return "unknown"
		}
	}
}
