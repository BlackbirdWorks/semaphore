// Package bodyread reads the body of an object store's answer into one buffer, within the limit of the call.
package bodyread

import (
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// spareDivisor makes the spare capacity that [rightSize] keeps a quarter of the body.
const spareDivisor = 4

// ErrTooLarge is the error of a body longer than the limit.
var ErrTooLarge = errors.New("bodyread: body too large")

// Read reads the body. With a content length it reads into one buffer of exactly that size. Without one it reads
// at most limit plus one byte (which tells an over-limit body from one at the limit), growing as the body arrives,
// and returns a buffer of exactly the size of the body (its capacity is its length), so that a body much smaller
// than the limit does not keep a limit-sized buffer. It never returns more than limit bytes.
//
// A negative content length (net/http reports -1 for an unknown one) is read as no content length.
//
// A body longer than limit is [ErrTooLarge], whatever else the same read returned: the answer does not depend on a
// transfer error that came after the extra byte. A body that ends before its content length is
// [io.ErrUnexpectedEOF]; any other transfer error is returned as it is.
func Read(body io.Reader, contentLength *int64, limit int64) ([]byte, error) {
	if contentLength == nil || *contentLength < 0 {
		return readUnknownLength(body, limit)
	}

	if *contentLength > limit {
		return nil, ErrTooLarge
	}

	buf := make([]byte, *contentLength)
	read := 0

	for read < len(buf) {
		n, err := body.Read(buf[read:])
		read += n

		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}

			// Preserve non-EOF errors (such as SDK checksum mismatches) even when n fills the buffer.
			return nil, fmt.Errorf("read body: %w", err)
		}
	}

	if int64(read) < *contentLength {
		// the body ended before its content length: a broken transfer
		return nil, io.ErrUnexpectedEOF
	}

	// Drain EOF with a stack probe so checksum validation and trailer errors always run (HTTP/2 and empty bodies).
	var probe [1]byte

	extra, probeErr := body.Read(probe[:])
	if extra > 0 {
		if *contentLength >= limit {
			return nil, ErrTooLarge
		}

		return nil, io.ErrUnexpectedEOF
	}

	if probeErr != nil && !errors.Is(probeErr, io.EOF) {
		return nil, fmt.Errorf("read body: %w", probeErr)
	}

	return buf, nil
}

// readUnknownLength reads a body whose length the answer did not give.
func readUnknownLength(body io.Reader, limit int64) ([]byte, error) {
	data, err := boundedio.Read(body, limit)
	if err != nil {
		if errors.Is(err, boundedio.ErrTooLarge) {
			return nil, ErrTooLarge
		}

		return nil, fmt.Errorf("read unsized body: %w", err)
	}

	return rightSize(data), nil
}

// rightSize returns data with no spare capacity. When the spare capacity is small it only caps the capacity (no
// second buffer: the peak stays near the size of the body); when it is large (a small body that ReadAll grew past)
// it copies into a buffer of exactly the size, which is cheap because the body is small.
func rightSize(data []byte) []byte {
	if spare := cap(data) - len(data); spare <= len(data)/spareDivisor {
		return slices.Clip(data)
	}

	out := make([]byte, len(data))
	copy(out, data)

	return out
}
