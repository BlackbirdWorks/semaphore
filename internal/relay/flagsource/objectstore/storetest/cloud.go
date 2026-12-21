package storetest

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

// The case and the reason of what the cloud stores (Google Cloud Storage, Azure Blob Storage) do not offer.
const (
	// CaseContentAddressedETag is the name of the case that the ETag is a function of the bytes.
	CaseContentAddressedETag = "etag-is-content-addressed"
	// ReasonCloudETag is the reason the cloud stores give for waiving CapContentAddressedETag.
	ReasonCloudETag = "the ETag is a generation or a version of the blob: the same bytes give another one"
)

// WantGet is the outcome of one Get: a sentinel, or a FetchError with its fields, or an object.
type WantGet struct {
	Sentinel error
	Reason   string
	ETag     string
	// Marker is the marker of the bytes as a listing of the store gives it; empty for a store without a listing.
	Marker     string
	Body       string
	RetryAfter time.Duration
	Retryable  bool
	Throttled  bool
}

// Answer is a fixed answer of a test server.
type Answer struct {
	Headers map[string]string
	Body    string
	Status  int
}

// CloudWaivers is what the cloud stores do not offer: a content-addressed ETag.
func CloudWaivers() Waivers {
	return NewWaivers().With(CapContentAddressedETag, ReasonCloudETag)
}

// AssertGet checks the outcome of one Get against want.
func AssertGet(t *testing.T, want *WantGet, obj *objectstore.Object, err error) {
	t.Helper()

	switch {
	case want.Sentinel != nil:
		require.ErrorIs(t, err, want.Sentinel)
		assert.Equal(t, objectstore.Object{}, *obj)
	case want.Reason != "":
		fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok, "%v", err)
		assert.Equal(t, want.Reason, fetchErr.Reason)
		assert.Equal(t, want.Retryable, fetchErr.Retryable)
		assert.Equal(t, want.Throttled, fetchErr.Throttled)
		assert.Equal(t, want.RetryAfter, fetchErr.RetryAfter)
		assert.Equal(t, objectstore.Object{}, *obj)
	default:
		require.NoError(t, err)
		assert.Equal(t, objectstore.Object{ETag: want.ETag, Marker: want.Marker, Bytes: []byte(want.Body)}, *obj)
	}
}

// ServeHTTP writes the answer.
func (a Answer) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	for name, value := range a.Headers {
		w.Header().Set(name, value)
	}

	w.WriteHeader(a.Status)
	//nolint:errcheck // best-effort HTTP response write; client may have disconnected
	_, _ = w.Write([]byte(a.Body))
}
