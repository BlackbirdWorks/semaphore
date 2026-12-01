package manifestreader_test

import (
	"errors"
	"net/url"
)

var (
	errCause        = errors.New("the cause")
	errTransient    = errors.New("boom")
	errDenied       = errors.New("nope")
	errUnclassified = errors.New("unclassified")
)

// getQuery is the query of a GetObject request: x-id=GetObject, and the extra parameters given as name, value
// pairs. A test compares parsed values, so the order of the parameters does not matter and a missing, extra or
// duplicate one fails.
func getQuery(extra ...string) url.Values {
	query := url.Values{"x-id": {"GetObject"}}

	for i := 0; i+1 < len(extra); i += 2 {
		query.Add(extra[i], extra[i+1])
	}

	return query
}
