package urlredact

import (
	"encoding"
	"fmt"
	"io"
	"log/slog"
	"net/url"
)

// SecretPath is a URL whose path is a secret (a Slack, Discord or Microsoft Teams webhook, a generic webhook): with
// every verb, in a log, in JSON and in text it shows the scheme and the host only. Keep a URL of such a kind in this
// type where it is logged, put in an error or put in a status.
type SecretPath struct {
	shown string
}

// NewSecretPath returns the SecretPath of a parsed URL.
func NewSecretPath(u *url.URL) SecretPath {
	if u == nil {
		return SecretPath{}
	}

	return SecretPath{shown: reduceURL(u, true).String()}
}

// ParseSecretPath returns the SecretPath of a raw URL; a value that can not be parsed shows [RedactedURL].
func ParseSecretPath(raw string) SecretPath {
	return SecretPath{shown: RedactSecretPathURL(raw)}
}

// String implements [fmt.Stringer]: the scheme and the host.
func (s SecretPath) String() string { return s.shown }

// Format implements [fmt.Formatter]: every verb, including %+v and %#v, prints the scheme and the host only.
func (s SecretPath) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, s.shown)
}

// LogValue implements [slog.LogValuer].
func (s SecretPath) LogValue() slog.Value { return slog.StringValue(s.shown) }

// MarshalText implements [encoding.TextMarshaler], so JSON and YAML encoders show the scheme and the host only.
func (s SecretPath) MarshalText() ([]byte, error) { return []byte(s.shown), nil }

var (
	_ encoding.TextMarshaler = SecretPath{}
	_ fmt.Formatter          = SecretPath{}
	_ slog.LogValuer         = SecretPath{}
)
