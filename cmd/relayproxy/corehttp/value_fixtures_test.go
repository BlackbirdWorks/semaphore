package corehttp_test

import (


)

// The fixtures were captured with the test run on a checkout of the main branch before the value encodings existed:
// every response of the evaluation endpoints for the flag sets in testdata/fixtures/values, byte for byte.

type fixtureAnswer struct {
	ContentType string `json:"contentType"`
	ETag        string `json:"etag"`
	Body        string `json:"body"`
	Status      int    `json:"status"`
}
