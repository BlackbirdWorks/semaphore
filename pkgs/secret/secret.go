package secret

import (
	"context"
	"encoding"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strconv"

	"github.com/blackbirdworks/semaphore/internal/errlog"
)

// Redacted is the marker that a [Default] sealed value prints instead of its content.
const Redacted = "[REDACTED]"

var (
	_ encoding.TextMarshaler = Secret{}
	_ interface {
		MarshalJSON() ([]byte, error)
	} = Secret{}
	_ interface {
		MarshalYAML() (any, error)
	} = Secret{}
)

// Marker names the text that a sealed value prints. It is a type parameter so that the zero value of a sealed value
// prints the text too, with no field to forget.
type Marker interface {
	// Text is what the sealed value prints.
	Text() string
}

// Default is the marker [Redacted].
type Default struct{}

// Lower is the marker "[redacted]", for a value whose output was in lower case before the types were shared.
type Lower struct{}

// Sealed is a value that prints its marker with every fmt verb (%v %+v %#v %s %q %d %x %c %U ...), every encoder
// (JSON, text, YAML, as a value, a field, a map value or a map key) and every slog handler. It is a struct with one
// unexported field, so the content cannot be reached by a conversion.
//
// A Sealed is not meant to be a map key. As a key it encodes to the marker like everywhere else, so several keys give
// several JSON members with the same name, and a decoder keeps only one of them. That is deliberate: the content is
// never emitted, whatever it costs in entries.
//
// What cannot be covered: %p, reflection (including fmt's own printing of an unexported field holding a Sealed),
// unsafe, and a debugger or a core dump.
type Sealed[T any, M Marker] struct {
	value T
}

// Of is a value sealed with the [Default] marker.
type Of[T any] = Sealed[T, Default]

// Secret is a string credential sealed with the [Default] marker.
type Secret = Of[string]

// Text implements [Marker].
func (Default) Text() string { return Redacted }

// Text implements [Marker].
func (Lower) Text() string { return "[redacted]" }

// New seals a string credential.
func New(value string) Secret { return Secret{value: value} }

// Seal seals value with the [Default] marker.
func Seal[T any](value T) Of[T] { return Of[T]{value: value} }

// SealWith seals value with the marker M.
func SealWith[M Marker, T any](value T) Sealed[T, M] { return Sealed[T, M]{value: value} }

// Reveal returns the content. Pass it to the code that needs it and never print it.
func (s Sealed[T, M]) Reveal() T { return s.value } //nolint:ireturn // the type parameter

// IsZero reports whether the content is the zero value of its type: for a string, an empty one.
func (s Sealed[T, M]) IsZero() bool { return reflect.ValueOf(&s.value).Elem().IsZero() }

func (Sealed[T, M]) text() string {
	var marker M

	return marker.Text()
}

// Format implements [fmt.Formatter]: every verb prints the marker.
func (s Sealed[T, M]) Format(state fmt.State, _ rune) {
	errlog.Debug(context.Background(), "WriteString", errlog.Err(io.WriteString(state, s.text())))
}

// String implements [fmt.Stringer].
func (s Sealed[T, M]) String() string { return s.text() }

// GoString implements [fmt.GoStringer].
func (s Sealed[T, M]) GoString() string { return s.text() }

// LogValue implements [slog.LogValuer].
func (s Sealed[T, M]) LogValue() slog.Value { return slog.StringValue(s.text()) }

// MarshalJSON implements [json.Marshaler].
func (s Sealed[T, M]) MarshalJSON() ([]byte, error) { return strconv.AppendQuote(nil, s.text()), nil }

// MarshalText implements [encoding.TextMarshaler], also used by JSON for map keys.
func (s Sealed[T, M]) MarshalText() ([]byte, error) { return []byte(s.text()), nil }

// MarshalYAML implements the Marshaler interface of the YAML encoders.
func (s Sealed[T, M]) MarshalYAML() (any, error) { return s.text(), nil }
