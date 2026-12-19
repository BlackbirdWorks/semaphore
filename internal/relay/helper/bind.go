package helper

import (
	"errors"
	"net/http"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// MaxBodyBytes is the largest request body of the routes that take a flag configuration (1 MiB). A larger body is
// refused with 413.
const MaxBodyBytes = 1 << 20

// DefaultEvaluationMaxBodyBytes is the largest request body of the evaluation routes when the bootstrap does not set
// one (64 KiB): an evaluation context is a few hundred bytes and a bulk request with a list of flag keys a few
// kilobytes. A larger body is not read past the limit; the GO Feature Flag routes refuse it with 413
// and the OFREP routes with 400 INVALID_CONTEXT (the OFREP document has no 413).
const DefaultEvaluationMaxBodyBytes int64 = 64 << 10

// IsJSON reports whether the content type is application/json, whatever its parameters.
func IsJSON(contentType string) bool {
	base, _, _ := strings.Cut(contentType, ";")

	return strings.TrimSpace(base) == protocol.MIMEApplicationJSON
}

// BindBody decodes the JSON body of the request in target. An empty body leaves target untouched, another
// content type than JSON is refused with 415, a body of more than limit bytes with 413, and a body that can not be
// read or decoded with 400. A limit that is not positive is [DefaultEvaluationMaxBodyBytes].
func BindBody(w http.ResponseWriter, r *http.Request, target any, limit int64) error {
	if limit <= 0 {
		limit = DefaultEvaluationMaxBodyBytes
	}

	if r.ContentLength == 0 {
		return nil
	}

	if !IsJSON(r.Header.Get(protocol.HeaderContentType)) {
		if r.ContentLength > limit {
			// the refusal leaves the oversized body unread too
			CloseUnreadBody(w, r)
		}

		return NewHTTPError(http.StatusUnsupportedMediaType, http.StatusText(http.StatusUnsupportedMediaType))
	}

	if r.ContentLength > limit {
		// the body is not read: the connection ends with the answer, the client is not waited for
		CloseUnreadBody(w, r)

		return WrapHTTPError(http.StatusRequestEntityTooLarge, &boundedio.LimitError{Limit: limit})
	}

	// a body of unknown length is cut at the limit by the server, which then closes the connection instead of draining
	// what is left of the body
	if r.ContentLength < 0 {
		boundedio.LimitBody(w, r, limit)
	}

	// the body is user content: it is read into memory of this request only, never into a buffer that is reused, and
	// never more than the limit of it: a body of unknown length is cut at the limit, and a body of known
	// length is read into a buffer of that size once data has arrived (the length is never allocated before)
	data, err := boundedio.ReadSized(r.Body, r.ContentLength, limit)
	if err != nil {
		if boundedio.TooLarge(err) {
			return WrapHTTPError(http.StatusRequestEntityTooLarge, err)
		}

		return wrapBindError(err)
	}

	return DecodeJSON(data, target)
}

// DecodeJSON decodes a JSON document in target. A failure is a 400.
func DecodeJSON(data []byte, target any) error {
	err := jsonkit.Unmarshal(data, target)
	if err != nil {
		return WrapHTTPError(http.StatusBadRequest, err)
	}

	return nil
}

// BindRawBody is BindBody for a body that was read already, and checked against its content type.
func BindRawBody(contentType string, raw []byte, target any) error {
	if len(raw) == 0 {
		return nil
	}

	if !IsJSON(contentType) {
		return NewHTTPError(http.StatusUnsupportedMediaType, http.StatusText(http.StatusUnsupportedMediaType))
	}

	return DecodeJSON(raw, target)
}

// wrapBindError keeps the status of an error that has one and makes any other failure to read the body a 400.
func wrapBindError(err error) error {
	if _, ok := errors.AsType[StatusCoder](err); ok {
		return err
	}

	return WrapHTTPError(http.StatusBadRequest, err)
}
