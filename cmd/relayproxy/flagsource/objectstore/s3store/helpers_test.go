package s3store_test

import (
	"net/url"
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

// helloBody is the body the tests of the store read.
const helloBody = "hello"

const (
	// listPrefix is the prefix the listing tests list below.
	listPrefix = "sets/"
	// flagsA is a flag file key.
	flagsA = "flags/a.yaml"
	// firstSetKey is the first key of the buckets of fakeWithKeys.
	firstSetKey = listPrefix + "00000.yaml"
	// etagHeader is the response header of the ETag.
	etagHeader = "Etag"
	// opList and opHead name an operation of the store in a table.
	opList = "list"
	opHead = "head"
	// spanGet is the name of the span of a GetObject request.
	spanGet = "S3.GetObject"
)
