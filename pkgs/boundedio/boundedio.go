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
// [*LimitError], and nothing is returned. A read error is a [*ReadError] with the text of the reader's error, so
// [errors.Is] and [errors.As] find the error of the reader.
func Read(r io.Reader, limit int64) ([]byte, error) {
	window := limit
	if window < math.MaxInt64 {
		window++
	}

	data, err := drain(io.LimitReader(r, window))
	if int64(len(data)) > limit {
		return nil, &LimitError{Limit: limit}
	}

	if err != nil {
		return nil, err
	}

	return data, nil
}

// smallBody is the largest declared length that [ReadSized] reads into a buffer of exactly that size. It bounds what a
// connection that declares a body and then stalls can hold.
const smallBody = 4096

// ReadSized is [Read] for a stream whose length is declared (the Content-Length of a request). A declared length from
// 1 to smallBody is read into one buffer of that size plus one byte (at most smallBody), so the common small body
// makes one allocation, no growth step and no probe read for its end. The declared length is only a hint, never
// trusted: a connection that declares a small body and stalls holds at most smallBody bytes. Any other length
// (unknown or negative, zero, above smallBody, above limit) is read exactly as [Read] reads, so memory grows only with
// the bytes that arrived and nothing is allocated from the claim.
// A stream that is shorter than declared ends the read without an error, as with [Read]; a stream that is longer is
// read on within limit and answered as [Read] does.
func ReadSized(r io.Reader, size, limit int64) ([]byte, error) {
	if size <= 0 || size > smallBody || size > limit {
		return Read(r, limit)
	}

	// one byte more than declared, as far as smallBody allows: the end of a body that is as long as declared comes
	// in the same fill, with no probe read, and a byte past the declared length shows that the claim was short.
	buf := make([]byte, min(size+1, smallBody))

	filled, ended, err := fill(r, buf, 0)
	if ended {
		if int64(filled) > limit {
			return nil, &LimitError{Limit: limit}
		}

		return finishSized(buf[:filled], err)
	}

	if int64(len(buf)) == size {
		return readAfterFull(r, buf, limit)
	}

	return readRest(r, buf, limit)
}

// readRest finishes a read of a stream that filled its buffer, the byte past the declared size included: the rest is
// read within limit, and the result is what [Read] makes of the same stream.
func readRest(r io.Reader, buf []byte, limit int64) ([]byte, error) {
	return readMore(r, buf, nil, true, limit)
}

// fill reads r into buf from filled on until buf is full (ended is false) or the stream ended. The end is a nil error
// at [io.EOF] itself, as [drain] does, and the [*ReadError] of the read for any other.
func fill(r io.Reader, buf []byte, filled int) (int, bool, error) {
	for filled < len(buf) {
		got, err := r.Read(buf[filled:])
		filled += got

		if err != nil {
			if err == io.EOF {
				return filled, true, nil
			}

			return filled, true, readFailure(err)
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
				return nil, readFailure(err)
			}
		}

		buf = append(buf, probe[0])

		var failure error

		more := false

		switch err {
		case nil:
			more = true
		case io.EOF:
		default:
			failure = readFailure(err)
		}

		return readMore(r, buf, failure, more, limit)
	}
}

// readMore finishes a read whose buffer holds a byte past the declared size; failure is the error that came with that
// byte. With more, the stream has not ended and the rest is read within limit. More than limit bytes is a
// [*LimitError] before any read error, and an error that came with the byte is not lost.
func readMore(r io.Reader, buf []byte, failure error, more bool, limit int64) ([]byte, error) {
	// a buffer that is past limit already is the answer, whatever else the stream holds
	if int64(len(buf)) > limit {
		return nil, &LimitError{Limit: limit}
	}

	if more {
		var rest []byte

		rest, failure = drain(io.LimitReader(r, limit-int64(len(buf))+1))
		buf = append(buf, rest...)
	}

	if int64(len(buf)) > limit {
		return nil, &LimitError{Limit: limit}
	}

	return finishSized(buf, failure)
}

// ReadError is the error of a read of the stream that failed for a reason other than the limit. Its text is the text
// of the reader's own error, byte for byte: answers to clients quote it (a 400 for a body that broke off), and their
// golden files pin it. [errors.Is] and [errors.As] reach the reader's error through Unwrap. It is built only from a
// non-nil error, and never from [io.EOF], which is the end of the stream.
type ReadError struct {
	err error
}

// Error returns the text of the reader's error.
func (e *ReadError) Error() string { return e.err.Error() }

// Unwrap returns the reader's error.
func (e *ReadError) Unwrap() error { return e.err }

// readFailure is the [*ReadError] of err, the non-nil error of a read of the stream.
func readFailure(err error) error {
	return &ReadError{err: err}
}

// LimitBody makes the body of the request fail after limit bytes with a [*http.MaxBytesError], and tells the server
// to close the connection after the answer. Use it before a decoder that reads the body as a stream; [TooLarge]
// recognises the error it returns.
func LimitBody(w http.ResponseWriter, r *http.Request, limit int64) {
	r.Body = http.MaxBytesReader(serverWriter(w), r.Body, limit)
}

// serverWriter returns the writer of the server below the wrappers of w. The standard library asks the writer it is
// given, by type assertion and not through Unwrap, to close the connection once the limit is hit, so a wrapping
// writer would never get the request. A wrapper is followed through its Unwrap method, like [http.ResponseController]
// does; a writer without Unwrap is returned as it is.
func serverWriter(w http.ResponseWriter) http.ResponseWriter {
	for {
		inner, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return w
		}

		next := inner.Unwrap()
		if next == nil {
			return w
		}

		w = next
	}
}

// ReadBody reads the body of a request within limit, like [Read], and has the server close the connection when the
// body is longer (see [http.MaxBytesReader]). A body that is too large is a [*LimitError]; any other error is the
// error of the read.
func ReadBody(w http.ResponseWriter, body io.ReadCloser, limit int64) ([]byte, error) {
	data, err := drain(http.MaxBytesReader(serverWriter(w), body, limit))
	if err != nil {
		if TooLarge(err) {
			return nil, &LimitError{Limit: limit}
		}

		return nil, err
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

// ReadPrefix reads at most limit bytes of r and returns them. Unlike [Read] it is not an error when the stream has
// more: the rest is not read and the prefix is returned (an error answer that is quoted in a message and cut). A read
// error is returned as a [*ReadError], with the bytes read before it.
func ReadPrefix(r io.Reader, limit int64) ([]byte, error) {
	return drain(io.LimitReader(r, limit))
}

// drain reads r to its end. The end of the stream is not an error; any other read error is returned, as a
// [*ReadError], with the bytes read before it. The result is never nil. It is the one place that reads a stream without
// a limit of its own: every caller wraps r in a limit first.
//
// The bytes arrive in chunks that grow by half each time and are never copied while the stream is read; one copy into
// a buffer of exactly the size of the stream ends the read. That keeps the bytes allocated near twice the size of the
// stream, where a buffer that doubles and copies at each step allocates about four times that size.
func drain(r io.Reader) ([]byte, error) {
	const (
		firstChunk = 512
		firstNext  = 256
		spareShare = 16
		growthDiv  = 2
	)

	chunk := make([]byte, 0, firstChunk)
	next := firstNext

	var (
		full  [][]byte
		total int
	)

	for {
		got, err := r.Read(chunk[len(chunk):cap(chunk)])
		chunk = chunk[:len(chunk)+got]

		if err != nil {
			if len(full) == 0 {
				return chunk, endOf(err)
			}

			return joinChunks(full, chunk, total+len(chunk)), endOf(err)
		}

		if cap(chunk)-len(chunk) < cap(chunk)/spareShare {
			full = append(full, chunk)
			total += len(chunk)
			chunk = make([]byte, 0, next)
			next += next / growthDiv
		}
	}
}

// endOf is the result of a read that ended with err: nil for the end of the stream itself, the [*ReadError] for any
// other.
func endOf(err error) error {
	if err == io.EOF {
		return nil
	}

	return readFailure(err)
}

// joinChunks copies the chunks and the last one into one buffer of exactly size bytes.
func joinChunks(full [][]byte, last []byte, size int) []byte {
	out := make([]byte, 0, size)

	for _, c := range full {
		out = append(out, c...)
	}

	return append(out, last...)
}
