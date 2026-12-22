package helper

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"

	"github.com/danielgtaylor/huma/v2"

	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// Predefined errors of the statuses used without a message of their own. Their message is the text of the status.
var (
	ErrUnauthorized = StatusError(http.StatusUnauthorized)
	ErrNotFound     = StatusError(http.StatusNotFound)
)

// errResponseSent marks an error of [WriteJSON] whose response is already on its way: the status is sent, so
// [Handle] must not write an error body behind it.
var errResponseSent = errors.New("the response is sent")

// HTTPError is an error that carries the status code of the response and the message sent to the client. The
// body sent for it is {"message": ...}, plus {"error": ...} when the relay proxy runs with the debug level.
type HTTPError struct {
	err     error
	cause   error
	Message string
	Code    int
}

// ErrorBody is the JSON body sent for an error.
type ErrorBody struct {
	Message string `example:"Not Found"                                  json:"message"`
	Error   string `example:"the wrapped error, only at the debug level" json:"error,omitempty"`
}

// StatusError is the error of a status that has no HTTPError: the body is the text of the status.
type StatusError int

// StatusCoder is an error that carries the HTTP status to answer with.
type StatusCoder interface {
	error
	StatusCode() int
}

// NewHTTPError returns an HTTPError with the given status code and message.
func NewHTTPError(code int, message string) *HTTPError {
	return &HTTPError{Code: code, Message: message}
}

// WrapHTTPError returns an HTTPError with the status code, the text of the status as message and err as the
// wrapped error (exposed in the body at the debug level only).
func WrapHTTPError(code int, err error) *HTTPError {
	return &HTTPError{Code: code, Message: http.StatusText(code), err: err}
}

// WrapHTTPErrorMessage is [WrapHTTPError] with a message of its own: the client always gets the message, and the
// wrapped error (the text of the decoder, of a network read, of a lookup) only at the debug level.
func WrapHTTPErrorMessage(code int, message string, err error) *HTTPError {
	return &HTTPError{Code: code, Message: message, err: err}
}

// ErrorText is the text of err that a body that carries a free text (an errorDetails) may send. At the debug level it
// is the whole text of the error. Otherwise it is the text without the error that an [HTTPError] wraps: the code and
// the message, the same as before the wrapped error was added. An error that is not an HTTPError has no text that is
// known to be safe, so it gives the text of its status.
func ErrorText(err error, exposeError bool) string {
	if exposeError {
		return err.Error()
	}

	if httpErr, ok := errors.AsType[*HTTPError](err); ok {
		if httpErr.err == nil {
			return err.Error()
		}

		message := httpErr.Message
		if message == "" {
			message = http.StatusText(httpErr.Code)
		}

		return fmt.Sprintf("code=%d, message=%v", httpErr.Code, message)
	}

	code, _ := ErrorResponse(err, false)

	return http.StatusText(code)
}

// WithCause records the error that made the response, for [errors.Is] and [errors.As]: unlike the wrapped error of
// [WrapHTTPError], it is never sent in the body.
func (e *HTTPError) WithCause(cause error) *HTTPError {
	e.cause = cause

	return e
}

// StatusCode returns the status code of the response.
func (e *HTTPError) StatusCode() int { return e.Code }

// GetStatus makes HTTPError a huma.StatusError.
func (e *HTTPError) GetStatus() int { return e.Code }

// ContentType keeps the content type of the negotiation (huma defaults an error to application/problem+json).
func (*HTTPError) ContentType(ct string) string { return ct }

// Schema documents the error as the body it is sent as.
func (*HTTPError) Schema(r huma.Registry) *huma.Schema {
	return r.Schema(reflect.TypeFor[ErrorBody](), true, "ErrorBody")
}

// Unwrap returns the wrapped error.
func (e *HTTPError) Unwrap() error {
	if e.err != nil {
		return e.err
	}

	return e.cause
}

// Error implements the error interface.
func (e *HTTPError) Error() string {
	msg := e.Message
	if msg == "" {
		msg = http.StatusText(e.Code)
	}

	if e.err == nil {
		return fmt.Sprintf("code=%d, message=%v", e.Code, msg)
	}

	return fmt.Sprintf("code=%d, message=%v, err=%v", e.Code, msg, e.err.Error())
}

// Error returns the text of the status.
func (s StatusError) Error() string { return http.StatusText(int(s)) }

// StatusCode returns the status code.
func (s StatusError) StatusCode() int { return int(s) }

// ErrorResponse returns the status code and the body to send to the client for err: the status of the error
// when it has one (500 otherwise) and its message. exposeError adds the wrapped error to the body.
func ErrorResponse(err error, exposeError bool) (int, ErrorBody) {
	code := http.StatusInternalServerError

	if sc, ok := errors.AsType[StatusCoder](err); ok {
		if c := sc.StatusCode(); c != 0 {
			code = c
		}
	}

	if httpErr, ok := errors.AsType[*HTTPError](err); ok {
		body := ErrorBody{Message: httpErr.Message}
		if body.Message == "" {
			body.Message = http.StatusText(code)
		}

		if exposeError && httpErr.err != nil {
			body.Error = httpErr.err.Error()
		}

		return code, body
	}

	body := ErrorBody{Message: http.StatusText(code)}
	if exposeError {
		body.Error = err.Error()
	}

	return code, body
}

// ResponseSent wraps the error of a write that failed after the status of the response was sent: [Handle] then sends
// nothing behind it (a second status, a second body). The error is kept for the access log.
func ResponseSent(err error) error {
	return fmt.Errorf("%w: %w", errResponseSent, err)
}

// WriteJSON sends v as the JSON body of the response, with the status code. The body is encoded before the status is
// sent: a body that cannot be encoded is answered with 500 and the generic error body (the error is returned too), not
// with the status of the success that the caller meant and an empty body.
func WriteJSON(w http.ResponseWriter, code int, body any) error {
	h := w.Header()
	h.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	// the body is complete before the first byte is sent, in memory of this request
	data, err := jsonkit.MarshalWireLine(body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)

		failure, failed := jsonkit.MarshalWireLine(ErrorBody{Message: http.StatusText(http.StatusInternalServerError)})
		if failed == nil {
			//nolint:errcheck // best-effort HTTP response write; client may have disconnected
			_, _ = w.Write(failure)
		}

		return fmt.Errorf("encoding the JSON response: %w: %w", errResponseSent, err)
	}

	w.WriteHeader(code)

	_, err = w.Write(data)
	if err != nil {
		return fmt.Errorf("writing the JSON response: %w: %w", errResponseSent, err)
	}

	return nil
}

// WriteError sends the error as the response. It sends nothing for a HEAD request but the status.
func WriteError(w http.ResponseWriter, r *http.Request, err error, exposeError bool) {
	code, body := ErrorResponse(err, exposeError)
	h := w.Header()
	// the representation headers of the response that failed do not describe the error.
	h.Del("Content-Encoding")
	h.Del("Content-Length")
	h.Del("Content-Disposition")

	if r.Method == http.MethodHead {
		w.WriteHeader(code)
		// commit the response now: the router must not add a body of its own.
		//nolint:errcheck // best-effort flush on client stream that may have disconnected
		_ = http.NewResponseController(w).Flush()

		return
	}

	//nolint:errcheck // best-effort HTTP error response write; connection may already be closed
	_ = WriteJSON(w, code, body)
}

// Handle makes a handler that returns the error to send a [http.Handler]: the error is sent as the response, and
// kept for the access log.
func Handle(h func(http.ResponseWriter, *http.Request) error, exposeError bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := h(w, r)
		if err != nil {
			HandleError(w, r, err, exposeError)
		}
	})
}

// HandleError sends the error that a handler returned as the response and keeps it for the access log.
func HandleError(w http.ResponseWriter, r *http.Request, err error, exposeError bool) {
	requestlog.RecordError(r.Context(), err)

	// a client that is gone (its request was cancelled) receives no error: writing one would only make the
	// access log of the request an error line for a failure that nobody saw
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}

	// a response that WriteJSON already sent (its 500 for a body that cannot be encoded) is whole: a second
	// body would follow it as a second JSON document
	if errors.Is(err, errResponseSent) {
		return
	}

	WriteError(w, r, err, exposeError)
}

// CloseUnreadBody makes the server close the connection after the answer, for a request whose body is refused without
// being read. Without it, net/http reads up to 256 KiB of the unread body to reuse the connection before it sends the
// answer, so a client that announces a body and sends none holds the answer back until the read timeout. HTTP/2 is
// left alone: "Connection" is not sent there, and its stream is reset cheaply.
func CloseUnreadBody(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 1 && r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
}

// WriteRefusal sends a refusal whose JSON body is a constant (it ends with the newline of the encoder): nothing is
// built for it, a request that is refused costs no more than the answer. The body of the request is not read: on
// HTTP/1 a request that carries one gets "Connection: close", so the server closes the connection instead of reading
// up to 256 KiB of the body to reuse it (HTTP/2 resets the stream, which is already cheap, and "Connection" is not
// sent there: it would close the connection of the other requests it carries). It sends nothing but the status for a
// HEAD request, like [WriteError].
func WriteRefusal(w http.ResponseWriter, r *http.Request, code int, body string) {
	header := w.Header()
	header.Del("Content-Encoding")
	header.Del("Content-Length")
	header.Del("Content-Disposition")

	CloseUnreadBody(w, r)

	if r.Method == http.MethodHead {
		w.WriteHeader(code)
		//nolint:errcheck // best-effort flush on client stream that may have disconnected
		_ = http.NewResponseController(w).Flush()

		return
	}

	header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	w.WriteHeader(code)
	//nolint:errcheck // best-effort HTTP error response write; connection may already be closed
	_, _ = io.WriteString(w, body)
}

// HasBody reports whether a request with these Content-Length and Transfer-Encoding headers carries a body.
func HasBody(contentLength, transferEncoding string) bool {
	return transferEncoding != "" || (contentLength != "" && contentLength != "0")
}
