package dynamostore_test

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// pageTransport passes the requests on and notes the time that is left of the deadline of each; the request that
// stallAt names (counted from 1, zero for none) never gets an answer until its context ends.
type pageTransport struct {
	next    http.RoundTripper
	left    []time.Duration
	mu      sync.Mutex
	stallAt int
}

func (p *pageTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	deadline, has := req.Context().Deadline()

	p.mu.Lock()
	if has {
		p.left = append(p.left, time.Until(deadline))
	} else {
		p.left = append(p.left, -1)
	}

	stall := len(p.left) == p.stallAt
	p.mu.Unlock()

	if stall {
		<-req.Context().Done()

		return nil, fmt.Errorf("context: %w", context.Cause(req.Context()))
	}

	got, err := p.next.RoundTrip(req)
	if err != nil {
		return got, fmt.Errorf("round trip: %w", err)
	}

	return got, nil
}

func (p *pageTransport) deadlines() []time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]time.Duration(nil), p.left...)
}

func pagedStore(
	t *testing.T, pages int, transport *pageTransport, opts ...dynamostore.Option,
) *dynamostore.Store {
	t.Helper()

	srv := dynamofake.New(t)
	srv.SetPageSize(1)

	items := make([]string, 0, pages)
	for i := range pages {
		items = append(items, `{"flag":{"S":"f`+strconv.Itoa(i)+`"}}`)
	}

	srv.SetTable(table, items...)

	fac := factoryOn(
		t,
		srv.URL(),
		settings{retry: connection.Retry{MaxAttempts: 1}},
		connection.WithRoundTripper(transport),
	)

	return dynamostore.New(fac, connName, nil, opts...)
}

// The request timeout is the one of a page: every Scan has a deadline of its own, a later one than the page before.
func TestStore_Get_RequestTimeoutIsPerPage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		opts    []dynamostore.Option
		wantMax time.Duration
		wantMin time.Duration
	}{
		{name: "the default is 30 seconds", wantMin: 25 * time.Second, wantMax: 30 * time.Second},
		{
			name: "the setting", opts: []dynamostore.Option{dynamostore.WithRequestTimeout(time.Hour)},
			wantMin: 59 * time.Minute, wantMax: time.Hour,
		},
		{
			name: "zero keeps the default", opts: []dynamostore.Option{dynamostore.WithRequestTimeout(0)},
			wantMin: 25 * time.Second, wantMax: 30 * time.Second,
		},
		{
			name:    "a negative value keeps the default",
			opts:    []dynamostore.Option{dynamostore.WithRequestTimeout(-time.Hour)},
			wantMin: 25 * time.Second,
			wantMax: 30 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := &pageTransport{next: testclient.New(t).Transport}
			store := pagedStore(t, 5, transport, tt.opts...)

			_, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			left := transport.deadlines()
			require.Len(t, left, 5)

			for _, each := range left {
				assert.Greater(t, each, tt.wantMin, "every page has the whole timeout, not what is left of the first")
				assert.LessOrEqual(t, each, tt.wantMax)
			}
		})
	}
}

// A page that takes longer than the request timeout fails the read with the deadline, also after pages that were
// fast. The timeout is long: only the page that the fake holds uses it up.
func TestStore_Get_PageOverTheTimeout(t *testing.T) {
	t.Parallel()

	srv, store := fakeStoreWith(t, dynamostore.WithRequestTimeout(500*time.Millisecond))
	srv.SetPageSize(1)
	srv.SetTable(table, itemA, `{"flag":{"S":"b"}}`, `{"flag":{"S":"c"}}`, `{"flag":{"S":"d"}}`)
	srv.StallFrom(3)

	_, err := read(t.Context(), store, keyFlags, "")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	fetch, isFetch := errAsFetch(err)
	require.True(t, isFetch)
	assert.True(t, fetch.Retryable)
	assert.Len(t, srv.Requests(), 3, "the read stops at the page that was held")
}

// deadlineOnSignal is a context whose deadline passes when its channel is closed: Err is then
// [context.DeadlineExceeded], as for a timer, but the moment is the test's, not the wall clock's.
type deadlineOnSignal struct {
	passed <-chan struct{}
}

func (deadlineOnSignal) Deadline() (time.Time, bool) { return time.Time{}, false }

func (d deadlineOnSignal) Done() <-chan struct{} { return d.passed }

func (deadlineOnSignal) Value(any) any { return nil }

func (d deadlineOnSignal) Err() error {
	select {
	case <-d.passed:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// A table that never ends (pages with no item and a cursor) is ended by the deadline of the whole read, which the
// store sets itself: the caller's context has no deadline, so nothing else can end the read. The timer is real and
// short; a slow machine only makes the test slower. The read is cut by the test after stopPages pages, far more than
// the timer lets through, so a store without the deadline fails the test instead of running for ever.
func TestStore_Get_WholeReadDeadline(t *testing.T) {
	t.Parallel()

	const stopPages = 100_000

	srv, store := fakeStoreWith(t, dynamostore.WithRequestTimeout(50*time.Millisecond))
	srv.SetTable(table)
	srv.SetEndless(table)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() {
		select {
		case <-srv.Reached(stopPages):
			cancel()
		case <-ctx.Done():
		}
	}()

	_, err := read(ctx, store, keyFlags, "")
	require.ErrorIs(t, err, context.DeadlineExceeded, "the read ends with the deadline, not with the cut of the test")

	fetch, isFetch := errAsFetch(err)
	require.True(t, isFetch)
	assert.True(t, fetch.Retryable)
}

// A table that never ends (pages with no item and a cursor) ends with the deadline of the whole read. The deadline
// passes when the fake has seen the second page request, so the pages did go on until it.
func TestStore_Get_EndlessPages(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t)
	srv.SetTable(table)
	srv.SetEndless(table)

	_, err := read(deadlineOnSignal{passed: srv.Reached(2)}, store, keyFlags, "")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	fetch, isFetch := errAsFetch(err)
	require.True(t, isFetch)
	assert.True(t, fetch.Retryable)
	assert.GreaterOrEqual(t, len(srv.Requests()), 2, "the pages went on until the deadline of the whole read")
}

// The items that are left out count toward the size limit.
func TestStore_Get_LeftOutItemsCountForTheLimit(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t)
	srv.SetPageSize(1)

	items := make([]string, 0, 5)
	for range 5 {
		items = append(items, `{"note":{"S":"`+strings.Repeat("x", 100)+`"},"blob":{"B":"AAEC"}}`)
	}

	srv.SetTable(table, items...)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 150})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
	assert.Len(t, srv.Requests(), 2, "the read stops when what was scanned is over the limit")
}
