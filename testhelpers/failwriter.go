package testhelpers

import (
	"errors"
	"net/http"
	"net/http/httptest"
)

// ErrWriteFailed is the error of the body writes of a [FailingWriter].
var ErrWriteFailed = errors.New("write failed: i/o timeout")

// FailingWriter is a response writer whose body writes fail (a write deadline, a broken pipe) after the status was
// accepted. It records every status that was written.
type FailingWriter struct {
	*httptest.ResponseRecorder

	// Statuses are the statuses that were written, in order.
	Statuses []int
}

// NewFailingWriter returns a [FailingWriter] on an empty recorder.
func NewFailingWriter() *FailingWriter {
	return &FailingWriter{ResponseRecorder: httptest.NewRecorder()}
}

// WriteHeader records the status.
func (w *FailingWriter) WriteHeader(code int) {
	w.Statuses = append(w.Statuses, code)
	w.ResponseRecorder.WriteHeader(code)
}

// Write fails.
func (w *FailingWriter) Write([]byte) (int, error) { return 0, ErrWriteFailed }

var _ http.ResponseWriter = (*FailingWriter)(nil)
