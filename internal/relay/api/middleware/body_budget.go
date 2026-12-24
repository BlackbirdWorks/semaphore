package middleware

import (
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	// refusedBodyBudget is the refusal of a request when the bodies in flight hold as many bytes as they may.
	refusedBodyBudget = `{"message":"Too many data collector requests in flight, retry later"}` + "\n"
	// bodyBudgetRetrySeconds is the Retry-After of that refusal: a collector request is over in well under a second.
	bodyBudgetRetrySeconds = "1"
	// firstChunkBytes and largestChunkBytes bound the pieces a body is read in: they double from the first.
	firstChunkBytes   = 4 << 10
	largestChunkBytes = 256 << 10
	chunkGrowth       = 2
)

// errBudgetSpent stops the read of a body that the budget of the bodies in flight has no room for.
var errBudgetSpent = errors.New("the request bodies in flight hold as many bytes as they may")

// chunkReader reads the pieces of a body that was read already, letting go of each once it is read, and then what
// follows them.
type chunkReader struct {
	rest   io.Reader
	chunks [][]byte
}

// humaContext is [huma.Context] under a name that its method Context does not hide when it is embedded.
type humaContext = huma.Context

// bufferedContext is a request whose body was read before the handler.
type bufferedContext struct {
	humaContext

	body io.Reader
}

// failedReader is the end of a body whose read failed: the framework words the failure.
type failedReader struct{ err error }

// BodyBudget bounds the bytes of the request bodies that an operation holds at one time, from their read to the end of
// their handler. A request that does not fit gets 503 and a Retry-After. A request that is alone is always let
// through, so a body larger than limit is not refused for ever. The bytes count as they arrive, never by the length a
// client declares, so a client that sends nothing holds nothing. maxBody is the body limit of the operation and
// readTimeout its bound for reading a body (zero or less is none). Put it after the authorizer.
func BodyBudget(limit, maxBody int64, readTimeout time.Duration) func(huma.Context, func(huma.Context)) {
	held := &atomic.Int64{}

	return func(hctx huma.Context, next func(huma.Context)) {
		var own int64

		defer func() { held.Add(-own) }()

		source := hctx.BodyReader()
		if source == nil {
			next(hctx)

			return
		}

		if readTimeout > 0 {
			// best effort, as the framework does it: not every transport has a read deadline
			hctx.SetReadDeadline(time.Now().Add(readTimeout)) //nolint:errcheck,forbidigo,gosec // wall time
		}

		chunks, rest, err := readWithin(source, maxBody, func(n int64) bool {
			own += n
			total := held.Add(n)

			return total <= limit || total == own
		})
		if errors.Is(err, errBudgetSpent) {
			refuseBody(hctx)

			return
		}

		next(bufferedContext{humaContext: hctx, body: &chunkReader{chunks: chunks, rest: rest}})
	}
}

// readWithin reads a body until it ends or holds more than maxBody bytes, asking take for the room of every piece.
// rest is what comes after the pieces: the end, the error of the read, or the unread part of a body over maxBody,
// which the framework then refuses as it would have.
func readWithin(source io.Reader, maxBody int64, take func(int64) bool) ([][]byte, io.Reader, error) {
	var (
		chunks [][]byte
		total  int64
		ended  error
	)

	for size := firstChunkBytes; ended == nil && (maxBody <= 0 || total <= maxBody); size = min(chunkGrowth*size,
		largestChunkBytes) {
		chunk := make([]byte, size)

		read, err := io.ReadFull(source, chunk)
		if read > 0 {
			if !take(int64(read)) {
				return nil, nil, errBudgetSpent
			}

			chunks, total = append(chunks, chunk[:read]), total+int64(read)
		}

		ended = err
	}

	// the end of the body, also of one that was cut off: it reports that again when it is read past its end
	if ended == nil || errors.Is(ended, io.EOF) || (errors.Is(ended, io.ErrUnexpectedEOF) && len(chunks) > 0) {
		return chunks, source, nil
	}

	return chunks, failedReader{err: ended}, nil
}

func (f failedReader) Read([]byte) (int, error) { return 0, f.err }

func (r *chunkReader) Read(dst []byte) (int, error) {
	if len(r.chunks) == 0 {
		return r.rest.Read(dst) //nolint:wrapcheck // the reader must keep the error of the body as it is
	}

	copied := copy(dst, r.chunks[0])

	r.chunks[0] = r.chunks[0][copied:]
	if len(r.chunks[0]) == 0 {
		r.chunks[0] = nil
		r.chunks = r.chunks[1:]
	}

	return copied, nil
}

// BodyReader is the body that was read.
func (c bufferedContext) BodyReader() io.Reader { return c.body }

// refuseBody answers 503 and ends the connection of a body that is not read to its end.
func refuseBody(hctx huma.Context) {
	if hctx.Version().ProtoMajor == 1 {
		hctx.SetHeader("Connection", "close")
	}

	hctx.SetHeader(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	hctx.SetHeader(retryAfterHeader, bodyBudgetRetrySeconds)
	hctx.SetHeader("Cache-Control", "no-store")
	hctx.SetStatus(http.StatusServiceUnavailable)
	//nolint:errcheck // best-effort HTTP response write; client may have disconnected
	_, _ = io.WriteString(hctx.BodyWriter(), refusedBodyBudget)
}
