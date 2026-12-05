package boundedio

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
)

// ErrTooLarge is the error of a stream that has more bytes than the limit.
var ErrTooLarge = errors.New("too large")

// LimitError is the error of a stream with more than Limit bytes. It matches [ErrTooLarge] with [errors.Is]. It holds
// the limit only, never what was read.
type LimitError struct {
	Limit int64
}

// Error describes the limit.
func (e *LimitError) Error() string {
	return fmt.Sprintf("more than %d bytes: %s", e.Limit, ErrTooLarge)
}

// Is reports whether target is [ErrTooLarge].
func (*LimitError) Is(target error) bool { return target == ErrTooLarge }

// Read reads r to its end and returns what it read. It reads at most limit bytes: a stream with one byte more is a
// [*LimitError], and nothing is returned. A read error is returned as it is.
func Read(r io.Reader, limit int64) ([]byte, error) {
	window := limit
	if window < math.MaxInt64 {
		window++
	}

	data, err := io.ReadAll(io.LimitReader(r, window))
	if int64(len(data)) > limit {
		return nil, &LimitError{Limit: limit}
	}

	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	return data, nil
}

// ReadSized is [Read] for a stream whose length is declared (the Content-Length of a request). A declared length from
// 1 to limit is read into a buffer of exactly that size, so the common case makes one allocation and no growth steps.
// The declared length is only a hint, never trusted: a stream that is shorter ends the read without an error, as
// with [Read]; a stream that is longer is read on within limit and answered as [Read] does. A length that is unknown
// (negative), zero or above limit is read exactly as [Read] reads, and nothing is allocated from it.
func ReadSized(r io.Reader, size, limit int64) ([]byte, error) {
	if size <= 0 || size > limit {
		return Read(r, limit)
	}

	buf := make([]byte, size)
	filled := 0

	for filled < len(buf) {
		n, err := r.Read(buf[filled:])
		filled += n

		if err != nil {
			if errors.Is(err, io.EOF) {
				return buf[:filled], nil
			}

			return nil, fmt.Errorf("%w", err)
		}
	}

	return readAfterFull(r, buf, limit)
}

// readAfterFull finishes a read of a stream that filled its declared size: it ends there, or has more bytes that are
// read within limit.
func readAfterFull(r io.Reader, buf []byte, limit int64) ([]byte, error) {
	var probe [1]byte

	for {
		n, err := r.Read(probe[:])
		if n > 0 {
			rest, readErr := io.ReadAll(io.LimitReader(r, limit-int64(len(buf))))
			data := append(append(buf, probe[0]), rest...)

			if int64(len(data)) > limit {
				return nil, &LimitError{Limit: limit}
			}

			if readErr != nil {
				return nil, fmt.Errorf("%w", readErr)
			}

			return data, nil
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				return buf, nil
			}

			return nil, fmt.Errorf("%w", err)
		}
	}
}

// LimitBody makes the body of the request fail after limit bytes with a [*http.MaxBytesError], and tells the server
// to close the connection after the answer. Use it before a decoder that reads the body as a stream; [TooLarge]
// recognises the error it returns.
func LimitBody(w http.ResponseWriter, r *http.Request, limit int64) {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
}

// ReadBody reads the body of a request within limit, like [Read], and has the server close the connection when the
// body is longer (see [http.MaxBytesReader]). A body that is too large is a [*LimitError]; any other error is the
// error of the read.
func ReadBody(w http.ResponseWriter, body io.ReadCloser, limit int64) ([]byte, error) {
	data, err := io.ReadAll(http.MaxBytesReader(w, body, limit))
	if err != nil {
		if TooLarge(err) {
			return nil, &LimitError{Limit: limit}
		}

		return nil, fmt.Errorf("%w", err)
	}

	return data, nil
}

// TooLarge reports whether err is a stream with more than its limit: a [*LimitError], or the [*http.MaxBytesError]
// of a body that [LimitBody] bounded.
func TooLarge(err error) bool {
	if errors.Is(err, ErrTooLarge) {
		return true
	}

	_, ok := errors.AsType[*http.MaxBytesError](err)

	return ok
}
