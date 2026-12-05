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

// firstChunk is the size of the buffer that [ReadSized] reads a body into until that much of it has arrived: what
// [io.ReadAll] starts with.
const firstChunk = 512

// ReadSized is [Read] for a stream whose length is declared (the Content-Length of a request). A declared length from
// 1 to limit is read into a buffer of exactly that size, so the common case makes one allocation and no growth steps.
// The declared length is only a hint, never trusted, and nothing is allocated from it before data has arrived: the
// read starts in a buffer of at most 512 bytes, and the buffer of the declared size is allocated once that much of
// the body was received (a body that is not longer than that is read in a buffer of exactly its declared size). A
// connection that declares a large body and stalls so holds 512 bytes, not the declared size. A stream that is
// shorter than declared ends the read without an error, as with [Read]; a stream that is longer is read on within
// limit and answered as [Read] does. A length that is unknown (negative), zero or above limit is read exactly as
// [Read] reads, and nothing is allocated from it.
func ReadSized(r io.Reader, size, limit int64) ([]byte, error) {
	if size <= 0 || size > limit {
		return Read(r, limit)
	}

	buf := make([]byte, min(size, firstChunk))

	filled, ended, err := fill(r, buf, 0)
	if ended {
		return finishSized(buf[:filled], err)
	}

	if int64(len(buf)) < size {
		full := make([]byte, size)
		copy(full, buf)
		buf = full

		filled, ended, err = fill(r, buf, filled)
		if ended {
			return finishSized(buf[:filled], err)
		}
	}

	return readAfterFull(r, buf, limit)
}

// fill reads r into buf from filled on until buf is full (ended is false) or the stream ended. The end is a nil error
// at [io.EOF] itself, as for [io.ReadAll], and the wrapped error of the read for any other.
func fill(r io.Reader, buf []byte, filled int) (int, bool, error) {
	for filled < len(buf) {
		got, err := r.Read(buf[filled:])
		filled += got

		if err != nil {
			if err == io.EOF {
				return filled, true, nil
			}

			return filled, true, fmt.Errorf("%w", err)
		}
	}

	return filled, false, nil
}

// finishSized is the result of a read that ended: the data, or the error without data.
func finishSized(data []byte, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}

	return data, nil
}

// readAfterFull finishes a read of a stream that filled its declared size: it ends there, or has more bytes that are
// read within limit. The result is what [Read] makes of the same stream: more than limit bytes is a [*LimitError]
// before any read error, and an error that came with the first extra byte is not lost.
func readAfterFull(r io.Reader, buf []byte, limit int64) ([]byte, error) {
	var probe [1]byte

	for {
		got, err := r.Read(probe[:])
		if got == 0 {
			switch err {
			case nil:
				continue
			case io.EOF:
				return buf, nil
			default:
				return nil, fmt.Errorf("%w", err)
			}
		}

		buf = append(buf, probe[0])
		failure := err

		switch err {
		case nil:
			var rest []byte

			rest, failure = io.ReadAll(io.LimitReader(r, limit-int64(len(buf)-1)))
			buf = append(buf, rest...)
		case io.EOF:
			failure = nil
		}

		if int64(len(buf)) > limit {
			return nil, &LimitError{Limit: limit}
		}

		return finishSized(buf, wrapRead(failure))
	}
}

// wrapRead wraps the error of a read, and keeps nil.
func wrapRead(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%w", err)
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
