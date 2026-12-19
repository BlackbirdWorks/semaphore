// Package failwriter is a response writer for tests whose body writes fail after the status was accepted. It is a
// package of its own so that a test that needs only this writer does not link the heavy test servers of testhelpers.
package failwriter

import (
	"errors"
	"net/http"
	"net/http/httptest"
)

// ErrFailed is the error of the body writes of a [Writer].
var ErrFailed = errors.New("write failed: i/o timeout")

// Writer is a response writer whose body writes fail (a write deadline, a broken pipe) after the status was
// accepted. It records every status that was written.
type Writer struct {
	*httptest.ResponseRecorder

	// Statuses are the statuses that were written, in order.
	Statuses []int
}

// New returns a [Writer] on an empty recorder.
func New() *Writer {
	return &Writer{ResponseRecorder: httptest.NewRecorder()}
}

// WriteHeader records the status.
func (w *Writer) WriteHeader(code int) {
	w.Statuses = append(w.Statuses, code)
	w.ResponseRecorder.WriteHeader(code)
}

// Write fails.
func (*Writer) Write([]byte) (int, error) { return 0, ErrFailed }

var _ http.ResponseWriter = (*Writer)(nil)
