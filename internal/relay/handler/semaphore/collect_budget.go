package semaphore

import (
	"net/http"
	"sync/atomic"

	"github.com/danielgtaylor/huma/v2"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
)

const (
	// refusedInFlight is the message of the refusal of a request when the bodies being decoded hold as many bytes as
	// they may.
	refusedInFlight = "Too many data collector requests in flight, retry later"
	// inFlightRetrySeconds is the Retry-After of that refusal: a collector request is decoded well under a second.
	inFlightRetrySeconds = "1"
)

// inFlight bounds the bytes of the bodies that are being decoded and handled at one time. A body takes its share when
// it was read whole, so one that is still being sent holds nothing.
type inFlight struct {
	limit int64
	held  atomic.Int64
}

// take takes size bytes and returns the function that gives them back, to be deferred, or the 503 of a request that
// does not fit. A request that is alone is always let through, so a body over the limit is not refused for ever.
func (f *inFlight) take(size int) (func(), error) {
	own := int64(size)
	release := func() { f.held.Add(-own) }

	total := f.held.Add(own)
	if total <= f.limit || total == own {
		return release, nil
	}

	release()

	//nolint:wrapcheck // the framework reads the status and the headers from the error as it is
	return nil, huma.ErrorWithHeaders(
		helper.NewHTTPError(http.StatusServiceUnavailable, refusedInFlight),
		http.Header{"Retry-After": {inFlightRetrySeconds}, "Cache-Control": {"no-store"}})
}
