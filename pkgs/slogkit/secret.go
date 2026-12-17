package slogkit

import (
	"log/slog"

	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

// RedactedValue is what a [secret.Secret] prints instead of its content.
const RedactedValue = secret.Redacted

// Err is the attribute of an error, under the "error" key. A nil error gives an empty attribute, which the
// handlers skip.
func Err(err error) slog.Attr {
	if err == nil {
		return slog.Attr{}
	}

	return slog.Any(ErrorKey, err)
}
