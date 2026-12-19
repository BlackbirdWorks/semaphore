package ofrep

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep/ofrepctx"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// answerError is an error of reading the request whose text is the errorDetails of the OFREP answer: the text of
// the inner error is the text clients receive (pinned by the answer fixtures), so it is not prefixed. It keeps the
// inner error for [errors.Is] and [errors.As].
type answerError struct{ err error }

func (e answerError) Error() string { return e.err.Error() }

func (e answerError) Unwrap() error { return e.err }

// bindOFREPRequest reads and decodes the body of a request. It returns the request by value: the fast path builds it
// with no heap block of its own, only the fallback decoder needs an addressable one.
func bindOFREPRequest(w http.ResponseWriter, r *http.Request, limit int64) (model.OFREPEvalFlagRequest, error) {
	if r.ContentLength == 0 {
		return model.OFREPEvalFlagRequest{}, nil
	}

	data, err := readOFREPBody(w, r, limit)
	if err != nil {
		return model.OFREPEvalFlagRequest{}, err
	}

	return decodeOFREPRequest(data)
}

// bindStatus is the status of the answer to a request that could not be read: 413 for a body over the limit, 400 for
// every other failure. The answer body is the same for both.
func bindStatus(err error) int {
	if errors.Is(err, ErrBodyTooLarge) {
		return http.StatusRequestEntityTooLarge
	}

	return http.StatusBadRequest
}

// bodyTooLarge is the error of a body over the limit, the same for a declared length and for a chunked body (whose
// length is not known): both name the limit only.
func bodyTooLarge(limit int64) error {
	return fmt.Errorf("%w: the limit is %d", ErrBodyTooLarge, limit)
}

func readOFREPBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	if r.ContentLength > limit {
		return nil, bodyTooLarge(limit)
	}

	if !helper.IsJSON(r.Header.Get(protocol.HeaderContentType)) {
		return nil, answerError{helper.NewHTTPError(
			http.StatusUnsupportedMediaType,
			http.StatusText(http.StatusUnsupportedMediaType),
		)}
	}

	if r.ContentLength < 0 {
		boundedio.LimitBody(w, r, limit)
	}

	data, err := boundedio.ReadSized(r.Body, r.ContentLength, limit)
	if err != nil {
		if boundedio.TooLarge(err) {
			return nil, bodyTooLarge(limit)
		}

		if _, ok := errors.AsType[helper.StatusCoder](err); ok {
			return nil, answerError{err}
		}

		return nil, answerError{helper.WrapHTTPError(http.StatusBadRequest, err)}
	}

	return data, nil
}

// decodeOFREPRequest reads a plain {"context":{...}} body with [ofrepctx.Parse] and falls back to [helper.DecodeJSON]
// for any body that Parse does not answer for (an escape, a non-ASCII byte, a syntax irregularity).
func decodeOFREPRequest(data []byte) (model.OFREPEvalFlagRequest, error) {
	if ctx, ok := ofrepctx.Parse(data); ok {
		return model.OFREPEvalFlagRequest{Context: ctx}, nil
	}

	var decoded model.OFREPEvalFlagRequest

	err := helper.DecodeJSON(data, &decoded)
	if err != nil {
		return model.OFREPEvalFlagRequest{}, answerError{err}
	}

	return decoded, nil
}
