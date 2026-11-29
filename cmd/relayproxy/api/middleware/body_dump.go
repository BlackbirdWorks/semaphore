package middleware

import (
	"bytes"
	"io"
	"net/http"
)

// maxDumpedRequestBytes is the part of a request body that is kept for the dump, the rest is not dumped.
const maxDumpedRequestBytes = 16 << 10

// BodyDump gives the part of the body of every request that is not skipped to dump, once the request is handled. The
// body is not read ahead: the dump holds what the handler read (at most maxDumpedRequestBytes), so a request that the
// handler refuses without reading its body (a refused API key) costs the dump nothing.
func BodyDump(skipper func(r *http.Request) bool, dump func(r *http.Request, body []byte)) Func {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if skipper(r) {
				next.ServeHTTP(w, r)

				return
			}

			capture := &headBuffer{}
			if r.Body != nil {
				r.Body = struct {
					io.Reader
					io.Closer
				}{Reader: io.TeeReader(r.Body, capture), Closer: r.Body}
			}

			next.ServeHTTP(w, r)
			dump(r, capture.buf.Bytes())
		})
	}
}

// headBuffer keeps the first bytes that are written to it, and drops the rest.
type headBuffer struct {
	buf bytes.Buffer
}

func (h *headBuffer) Write(p []byte) (int, error) {
	if room := maxDumpedRequestBytes - h.buf.Len(); room > 0 {
		h.buf.Write(p[:min(len(p), room)])
	}

	return len(p), nil
}
