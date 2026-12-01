package storekit

import (
	"errors"
	"io"
	"io/fs"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit/internal/bodyread"
)

// ValidKey reports whether key is a clean relative slash path.
func ValidKey(key string) bool {
	return fs.ValidPath(key) && key != "." && !strings.ContainsAny(key, "\\\x00")
}

// Interrupted is the result of a Get whose context ended: the same shape as an S3 request that was cancelled.
func Interrupted(err error) error {
	return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
}

// ReadBody reads the body within limit (see [bodyread.Read]). A transfer error, and a body that ends before its
// Content-Length, are retryable.
func ReadBody(body io.Reader, contentLength *int64, limit int64) ([]byte, error) {
	data, err := bodyread.Read(body, contentLength, limit)

	switch {
	case err == nil:
		return data, nil
	case errors.Is(err, bodyread.ErrTooLarge):
		return nil, objectstore.ErrTooLarge
	default:
		return nil, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
	}
}

// WholeSecond is the time as every request of S3 can give it: HeadObject and GetObject carry it in the Last-Modified
// header, which has no fraction, and an endpoint that lists milliseconds (MinIO) would otherwise give another time for
// the same object by listing than by HEAD. The date of a flag set must be the same on every replica, whichever request
// each used.
func WholeSecond(when time.Time) time.Time { return when.Truncate(time.Second) }
