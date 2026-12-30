package relaycore_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const lastIsError = ": error"

var (
	errNotListing = errors.New("only the listing is asked for")
	errListDown   = errors.New("the store is down")
)

// listFails is the transport under a Google Cloud Storage connection whose listing always fails: it answers with the
// status, or with the error when there is one. The first listing waits for the gate, so the test decides when the first
// pass of the source ends.
type listFails struct {
	gate       chan struct{}
	err        error
	retryAfter string
	status     int
}

func (l *listFails) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(req.URL.Path, "/o") {
		return nil, errNotListing
	}

	select {
	case <-l.gate:
	case <-req.Context().Done():
		return nil, fmt.Errorf("listing: %w", context.Cause(req.Context()))
	}

	if l.err != nil {
		return nil, l.err
	}

	header := http.Header{"Content-Type": {"application/json"}}
	if l.retryAfter != "" {
		header.Set("Retry-After", l.retryAfter)
	}

	return &http.Response{
		StatusCode: l.status,
		Status:     http.StatusText(l.status),
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(`{"error":{"code":` + http.StatusText(l.status) + `}}`)),
		Request:    req,
	}, nil
}

// A refresh that asked for the first pass of a source whose listing fails in full returns once the flag data has
// handled the end of that pass: the status names the place as unread, and the failure is counted, at the moment Refresh
// returns. The wait is on every end of a pass that the source sent, and not on the passes that finished.
func TestCore_Refresh_FirstPassFailsInFull(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		wantLastError string
		wantReason    string // the reason of the answer, "error" when empty
		failure       listFails
	}{
		"the bucket does not exist": {failure: listFails{status: http.StatusNotFound}, wantLastError: ": not found"},
		"access is denied":          {failure: listFails{status: http.StatusForbidden}, wantLastError: ": denied"},
		"the request times out":     {failure: listFails{err: context.DeadlineExceeded}, wantLastError: lastIsError},
		"the store fails":           {failure: listFails{err: errListDown}, wantLastError: lastIsError},
		"the store asks for a wait": {
			failure: listFails{status: http.StatusTooManyRequests, retryAfter: "1200"}, wantLastError: lastIsError,
			wantReason: "waiting, as the store asked, until " +
				clock.Now().Add(20*time.Minute).UTC().Format(time.RFC3339),
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				wire := tt.failure
				wire.gate = make(chan struct{})

				opts := secretOptions(nil)
				deps, harness := newBubbleDeps(t, opts)
				deps.HTTPTransport = &wire

				doc := "version: 2\nconnections:\n  src:\n    type: googleStorage\n    bucket: flags\n" +
					"    endpoint: https://gcs.test/storage/v1/\n" +
					quietTail("    - {connection: src, prefix: flagsets/}\n", "")

				harness.start(t, parse(t, doc, opts), deps)
				synctest.Wait() // the core runs and its first listing waits for the gate

				type outcome struct {
					err error
					res relaycore.RefreshResult
				}

				done := make(chan outcome, 1)

				go func() {
					res, err := harness.core.Refresh(t.Context())
					done <- outcome{res: res, err: err}
				}()

				synctest.Wait()
				close(wire.gate)

				got := <-done

				// read at once: nothing waits between the return of Refresh and the status
				status := harness.core.Status().FlagSources
				require.NotEmpty(t, status.Data.Incomplete, "the unread place is in the status when Refresh returns")
				assert.Contains(t, status.Data.Incomplete[0].Source, "src")
				assert.Equal(t, "unavailable", status.Data.Incomplete[0].Reason)
				assert.True(t, strings.HasSuffix(status.Source.LastError, tt.wantLastError), status.Source.LastError)
				assert.Empty(t, status.Data.Waiting, "the place answered: it is not waited for")
				assert.Positive(t, status.Source.Failures, "the failed pass is counted")
				assert.Zero(t, status.Source.Passes, "no pass finished")
				assert.False(t, status.Data.Ready)
				assert.Equal(t, cmp.Or(tt.wantReason, "error"), got.res.Poll.Reason)
			})
		})
	}
}
