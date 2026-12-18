package mock

import (
	"errors"
	"io"
	"net/http"
)

// errNegativeBodySize is the answer to a [BodyHTTP] whose Size is below zero.
var errNegativeBodySize = errors.New("mock: the body size is negative")

// BodyHTTP is an HTTP client whose every answer is a 200 with a body of Size bytes, read as it is asked for and never
// held in memory: it tests what a retriever does with a body of a given length.
type BodyHTTP struct {
	// Size is the number of bytes of the body.
	Size int64
}

// Do answers the request.
func (c BodyHTTP) Do(*http.Request) (*http.Response, error) {
	if c.Size < 0 {
		return nil, errNegativeBodySize
	}

	return &http.Response{
		Status:        "OK",
		StatusCode:    http.StatusOK,
		Body:          io.NopCloser(io.LimitReader(repeatedByte{}, c.Size)),
		ContentLength: -1,
		Header:        http.Header{},
	}, nil
}

// repeatedByte is a reader of the byte "a" without an end.
type repeatedByte struct{}

func (repeatedByte) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'a'
	}

	return len(p), nil
}
