package s3store_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// fakeModified is the modification time of every object of the fake: it has a fraction of a second, which the store
// drops (the marker of a listing has a whole second).
const fakeModified = "2026-12-01T10:00:00.500Z"

// wantModified is fakeModified as the store reports it.
func wantModified() time.Time { return time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC) }

// fakeCounts is the number of requests of each kind that a fake answered.
type fakeCounts struct{ lists, gets, heads int }

// fakeObject is one object of the fake bucket.
type fakeObject struct {
	body string
	etag string
}

// fakeS3 is an in-memory S3 on the wire: it answers GetObject (with If-None-Match), HeadObject and ListObjectsV2 (with
// max-keys and continuation tokens, a page being the keys after the token) from a map, and counts the requests of each
// kind. Failures given to it are answered first, one for each request, before the bucket is consulted.
type fakeS3 struct {
	objects  map[string]fakeObject
	failures []httpStep
	seen     []seenRequest
	lists    int
	gets     int
	heads    int
	mu       sync.Mutex
}

func newFakeS3() *fakeS3 { return &fakeS3{objects: map[string]fakeObject{}} }

func (f *fakeS3) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.seen = append(f.seen, seenRequest{
		Method: req.Method, Path: req.URL.Path, IfNoneMatch: req.Header.Get("If-None-Match"),
		Query: parsedQuery(req.URL.RawQuery),
	})

	if len(f.failures) > 0 {
		step := f.failures[0]
		f.failures = f.failures[1:]

		if step.err != nil {
			return nil, step.err
		}

		return answer(req, step.status, step.header, step.body), nil
	}

	key := strings.TrimPrefix(strings.TrimPrefix(req.URL.Path, "/"+s3Bucket), "/")

	switch {
	case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
		f.lists++

		return f.list(req), nil
	case req.Method == http.MethodHead:
		f.heads++

		return f.head(req, key), nil
	case req.Method == http.MethodGet:
		f.gets++

		return f.get(req, key), nil
	}

	return answer(req, http.StatusMethodNotAllowed, nil, ""), nil
}

// put stores an object; the ETag is made of the key and the body, so a changed body is a changed ETag.
func (f *fakeS3) put(key, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	etag := fmt.Sprintf(`"%s-%d-%s"`, strings.ReplaceAll(key, "/", "_"), len(body), body)
	f.objects[key] = fakeObject{body: body, etag: etag}
}

func (f *fakeS3) counts() fakeCounts {
	f.mu.Lock()
	defer f.mu.Unlock()

	return fakeCounts{lists: f.lists, gets: f.gets, heads: f.heads}
}

func (f *fakeS3) requests() []seenRequest {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.seen)
}

func answer(req *http.Request, status int, header http.Header, body string) *http.Response {
	header = header.Clone()
	if header == nil {
		header = http.Header{}
	}

	header.Set("Content-Length", strconv.Itoa(len(body)))

	return &http.Response{
		StatusCode: status, Status: strconv.Itoa(status) + " " + http.StatusText(status), Header: header,
		Body: io.NopCloser(strings.NewReader(body)), Request: req,
	}
}

func (f *fakeS3) get(req *http.Request, key string) *http.Response {
	obj, found := f.objects[key]
	if !found {
		return answer(req, http.StatusNotFound, nil, noSuchKeyXML)
	}

	if req.Header.Get("If-None-Match") == obj.etag {
		return answer(req, http.StatusNotModified, http.Header{etagHeader: {obj.etag}}, "")
	}

	return answer(req, http.StatusOK, http.Header{etagHeader: {obj.etag}}, obj.body)
}

func (f *fakeS3) head(req *http.Request, key string) *http.Response {
	obj, found := f.objects[key]
	if !found {
		return answer(req, http.StatusNotFound, nil, "")
	}

	resp := answer(req, http.StatusOK, http.Header{
		etagHeader: {obj.etag}, "Last-Modified": {wantModified().Format(http.TimeFormat)},
	}, "")
	resp.Header.Set("Content-Length", strconv.Itoa(len(obj.body)))

	return resp
}

// list answers a page: the keys under the prefix, after the continuation token (the last key of the page before),
// at most max-keys of them. The page is truncated when keys are left, and its token is its last key.
func (f *fakeS3) list(req *http.Request) *http.Response {
	query := req.URL.Query()
	maxKeys, _ := strconv.Atoi(query.Get("max-keys"))

	if maxKeys <= 0 {
		maxKeys = 1000
	}

	maxKeys = min(maxKeys, 1000)

	var keys []string

	for key := range f.objects {
		if strings.HasPrefix(key, query.Get("prefix")) && key > query.Get("continuation-token") {
			keys = append(keys, key)
		}
	}

	slices.Sort(keys)

	truncated := len(keys) > maxKeys
	keys = keys[:min(len(keys), maxKeys)]

	var out strings.Builder

	out.WriteString(xmlHead + `<ListBucketResult><Name>` + s3Bucket + `</Name>`)
	out.WriteString(`<IsTruncated>` + strconv.FormatBool(truncated) + `</IsTruncated>`)

	if truncated {
		out.WriteString(`<NextContinuationToken>` + keys[len(keys)-1] + `</NextContinuationToken>`)
	}

	for _, key := range keys {
		obj := f.objects[key]
		out.WriteString(`<Contents><Key>` + key + `</Key><ETag>` + obj.etag + `</ETag><Size>` +
			strconv.Itoa(len(obj.body)) + `</Size><LastModified>` + fakeModified + `</LastModified></Contents>`)
	}

	out.WriteString(`</ListBucketResult>`)

	return answer(req, http.StatusOK, http.Header{"Content-Type": {"application/xml"}}, out.String())
}

// storeOn returns a store of the test bucket on a factory whose S3 client talks to rt.
func storeOn(t *testing.T, rt http.RoundTripper, opts ...connection.Option) *s3store.Store {
	t.Helper()

	fac := connection.New(append([]connection.Option{connection.WithRoundTripper(rt)}, opts...)...)
	require.NoError(t, fac.Set(s3Conn, s3Spec()))

	return s3store.New(fac, s3Conn, s3Bucket)
}

// fakeWithKeys is a bucket with n keys firstSetKey, ... of one byte each.
func fakeWithKeys(n int) *fakeS3 {
	fake := newFakeS3()
	for i := range n {
		fake.put(fmt.Sprintf("sets/%05d.yaml", i), "x")
	}

	return fake
}

func TestS3Store_List_Request(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantPrefix   string
		wantDelim    string
		wantToken    string
		wantMaxKeys  string
		wantNext     string
		wantFirstKey string
		req          objectstore.ListRequest
		wantKeys     int
	}{
		{
			name: "no limit asks the largest page, 1000 keys", req: objectstore.ListRequest{Prefix: listPrefix},
			wantPrefix: listPrefix, wantMaxKeys: "1000", wantKeys: 3, wantFirstKey: firstSetKey,
		},
		{
			name: "a limit over 1000 is cut to 1000", req: objectstore.ListRequest{Prefix: listPrefix, Limit: 5000},
			wantPrefix: listPrefix, wantMaxKeys: "1000", wantKeys: 3, wantFirstKey: firstSetKey,
		},
		{
			name: "a small limit is the page size and gives the token of the next page",
			req:  objectstore.ListRequest{Prefix: listPrefix, Limit: 2}, wantPrefix: listPrefix, wantMaxKeys: "2",
			wantKeys: 2, wantNext: "sets/00001.yaml", wantFirstKey: firstSetKey,
		},
		{
			name:       "the token starts the page after it",
			req:        objectstore.ListRequest{Prefix: listPrefix, Limit: 2, Token: firstSetKey},
			wantPrefix: listPrefix, wantToken: firstSetKey, wantMaxKeys: "2", wantKeys: 2,
			wantFirstKey: "sets/00001.yaml",
		},
		{
			name: "the delimiter is sent, an empty prefix is not", req: objectstore.ListRequest{Delimiter: "/"},
			wantDelim: "/", wantMaxKeys: "1000", wantKeys: 3, wantFirstKey: firstSetKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := fakeWithKeys(3)
			store := storeOn(t, fake)

			page, err := store.List(t.Context(), tt.req)
			require.NoError(t, err)

			reqs := fake.requests()
			require.Len(t, reqs, 1)
			assert.Equal(t, http.MethodGet, reqs[0].Method)
			assert.Equal(t, "/"+s3Bucket, reqs[0].Path)
			assert.Equal(t, "2", reqs[0].Query.Get("list-type"))
			assert.Equal(t, tt.wantPrefix, reqs[0].Query.Get("prefix"))
			assert.Equal(t, tt.wantDelim, reqs[0].Query.Get("delimiter"))
			assert.Equal(t, tt.wantToken, reqs[0].Query.Get("continuation-token"))
			assert.Equal(t, tt.wantMaxKeys, reqs[0].Query.Get("max-keys"))

			require.Len(t, page.Entries, tt.wantKeys)
			assert.Equal(t, tt.wantNext, page.Next)

			first := page.Entries[0]
			assert.Equal(t, tt.wantFirstKey, first.Key)
			assert.Equal(t, fake.objects[first.Key].etag+"/1", first.Marker, "the marker is the ETag and the size")
			assert.EqualValues(t, 1, first.Size)
			assert.True(t, wantModified().Equal(first.Modified), "modified %s is cut to the second", first.Modified)
		})
	}
}

// TestS3Store_List_Pages: a listing of N keys is ceil(N/1000) requests, each with the token of the page before, and
// the pages are every key once, in order.
func TestS3Store_List_Pages(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		keys         int
		wantRequests int
	}{
		{name: "empty bucket is one request", keys: 0, wantRequests: 1},
		{name: "1000 keys are one page", keys: 1000, wantRequests: 1},
		{name: "1001 keys are two pages", keys: 1001, wantRequests: 2},
		{name: "2500 keys are three pages", keys: 2500, wantRequests: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := fakeWithKeys(tt.keys)
			store := storeOn(t, fake)

			var (
				got   []string
				token string
			)

			for {
				page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix, Token: token})
				require.NoError(t, err)

				for _, entry := range page.Entries {
					got = append(got, entry.Key)
				}

				if page.Next == "" {
					break
				}

				token = page.Next
			}

			reqs := fake.requests()
			require.Len(t, reqs, tt.wantRequests)

			for i, req := range reqs {
				wantToken := ""
				if i > 0 {
					wantToken = fmt.Sprintf("sets/%05d.yaml", i*1000-1)
				}

				assert.Equal(t, wantToken, req.Query.Get("continuation-token"), "request %d", i)
			}

			require.Len(t, got, tt.keys)
			assert.True(t, slices.IsSorted(got))
			assert.Len(t, slices.Compact(slices.Clone(got)), tt.keys, "no key twice")
		})
	}
}

// TestS3Store_List_LoopGuards: a truncated page without a token, or with the token that was asked, is a failure of the
// store (retryable), never an endless listing.
func TestS3Store_List_LoopGuards(t *testing.T) {
	t.Parallel()

	truncated := func(token string) httpStep {
		body := xmlHead + `<ListBucketResult><IsTruncated>true</IsTruncated>`
		if token != "" {
			body += `<NextContinuationToken>` + token + `</NextContinuationToken>`
		}

		return httpStep{status: http.StatusOK, body: body + `</ListBucketResult>`}
	}

	tests := []struct {
		name  string
		token string
		step  httpStep
	}{
		{name: "truncated without a token", step: truncated("")},
		{name: "truncated with the token of the request", token: "same", step: truncated("same")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := storeOn(t, &scriptedTransport{steps: []httpStep{tt.step}})

			page, err := store.List(t.Context(), objectstore.ListRequest{Token: tt.token})
			require.ErrorIs(t, err, storekit.ErrListLoop)
			assert.Equal(t, objectstore.ListPage{}, page)

			var fetchErr *objectstore.FetchError

			require.ErrorAs(t, err, &fetchErr)
			assert.True(t, fetchErr.Retryable)
			assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
		})
	}
}

// failureRows are the answers of the service that every operation classifies the same way.
func failureRows() []struct {
	name          string
	wantReason    string
	steps         []httpStep
	wantRequests  int
	wantRetryable bool
	wantThrottled bool
} {
	return []struct {
		name          string
		wantReason    string
		steps         []httpStep
		wantRequests  int
		wantRetryable bool
		wantThrottled bool
	}{
		{
			name: "403 AccessDenied is denied and asked once", steps: []httpStep{{status: 403, body: deniedXML}},
			wantReason: objectstore.ReasonDenied, wantRequests: 1,
		},
		{
			name: "400 AuthorizationHeaderMalformed (wrong region) is denied and asked once",
			steps: []httpStep{{status: 400, body: xmlHead +
				`<Error><Code>AuthorizationHeaderMalformed</Code><Message>region</Message></Error>`}},
			wantReason: objectstore.ReasonDenied, wantRequests: 1,
		},
		{
			name: "404 NoSuchBucket is denied (configuration), asked once",
			steps: []httpStep{
				{status: 404, body: noSuchBucketXML},
			}, wantReason: objectstore.ReasonDenied, wantRequests: 1,
		},
		{
			name:       "500 on every attempt is retryable, three attempts",
			steps:      attempts3(httpStep{status: 500, body: internalXML}),
			wantReason: objectstore.ReasonError, wantRequests: 3, wantRetryable: true,
		},
		{
			name: "503 SlowDown is throttled", steps: attempts3(httpStep{status: 503, body: slowDownXML}),
			wantReason: objectstore.ReasonError, wantRequests: 3, wantRetryable: true, wantThrottled: true,
		},
		{
			name: "429 is throttled", steps: attempts3(httpStep{status: 429, body: slowDownXML}),
			wantReason: objectstore.ReasonError, wantRequests: 3, wantRetryable: true, wantThrottled: true,
		},
		{
			name: "429 without an error body is throttled by its status", steps: attempts3(httpStep{status: 429}),
			wantReason: objectstore.ReasonError, wantRequests: 3, wantRetryable: true, wantThrottled: true,
		},
		{
			name: "503 ServiceUnavailable is retryable and not throttled",
			steps: attempts3(httpStep{status: 503, body: xmlHead +
				`<Error><Code>ServiceUnavailable</Code><Message>x</Message></Error>`}),
			wantReason: objectstore.ReasonError, wantRequests: 3, wantRetryable: true,
		},
		{
			name:  "a connection that fails is retryable and not throttled",
			steps: attempts3(httpStep{err: io.ErrUnexpectedEOF}), wantReason: objectstore.ReasonError,
			wantRequests: 3, wantRetryable: true,
		},
	}
}

// TestS3Store_Operations_Failures: List and Head classify the answers of the service as Get does.
func TestS3Store_Operations_Failures(t *testing.T) {
	t.Parallel()

	ops := map[string]func(context.Context, *s3store.Store) error{
		opList: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.List(ctx, objectstore.ListRequest{})
			if err != nil {
				return fmt.Errorf("list: %w", err)
			}

			return nil
		},
		opHead: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.Head(ctx, "k")
			if err != nil {
				return fmt.Errorf("head: %w", err)
			}

			return nil
		},
	}

	for opName, call := range ops {
		for _, tt := range failureRows() {
			t.Run(opName+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				transport := &scriptedTransport{steps: tt.steps}

				err := call(t.Context(), storeOn(t, transport))

				var fetchErr *objectstore.FetchError

				require.ErrorAs(t, err, &fetchErr)
				assert.Equal(t, tt.wantReason, fetchErr.Reason)
				assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
				assert.Equal(t, tt.wantThrottled, fetchErr.Throttled)
				assert.Len(t, transport.requests(), tt.wantRequests)
			})
		}
	}
}

func TestS3Store_Head_AgreesWithList(t *testing.T) {
	t.Parallel()

	fake := fakeWithKeys(2)
	store := storeOn(t, fake)

	assert.True(t, store.CanHead())

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.NoError(t, err)

	got, err := store.Head(t.Context(), "sets/00001.yaml")
	require.NoError(t, err)
	assert.Equal(t, page.Entries[1].Key, got.Key)
	assert.Equal(t, page.Entries[1].Marker, got.Marker, "Head and List agree on the marker")
	assert.Equal(t, page.Entries[1].Size, got.Size)
	assert.True(t, wantModified().Equal(got.Modified))

	reqs := fake.requests()
	require.Len(t, reqs, 2)
	assert.Equal(t, http.MethodHead, reqs[1].Method)
	assert.Equal(t, "/"+s3Bucket+"/sets/00001.yaml", reqs[1].Path)

	_, err = store.Head(t.Context(), "sets/missing.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}

// TestS3Store_Operations_UnknownConnection: no connection of that name is a configuration problem for every
// operation, and nothing goes on the wire.
func TestS3Store_Operations_UnknownConnection(t *testing.T) {
	t.Parallel()

	ops := map[string]func(context.Context, *s3store.Store) error{
		"get": func(ctx context.Context, s *s3store.Store) error {
			_, err := s.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 10})
			if err != nil {
				return fmt.Errorf("get: %w", err)
			}

			return nil
		},
		opList: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.List(ctx, objectstore.ListRequest{})
			if err != nil {
				return fmt.Errorf("list: %w", err)
			}

			return nil
		},
		opHead: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.Head(ctx, "k")
			if err != nil {
				return fmt.Errorf("head: %w", err)
			}

			return nil
		},
	}

	for name, call := range ops {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			transport := &scriptedTransport{}
			fac := connection.New(connection.WithRoundTripper(transport))

			err := call(t.Context(), s3store.New(fac, "missing", s3Bucket))

			var fetchErr *objectstore.FetchError

			require.ErrorAs(t, err, &fetchErr)
			assert.Equal(t, objectstore.ReasonDenied, fetchErr.Reason)
			assert.False(t, fetchErr.Retryable)
			assert.Empty(t, transport.requests())
		})
	}
}

// TestS3Store_Operations_ContextEnds: a cancelled or expired context ends every operation with a retryable failure
// that keeps the cause, and the service is not asked more than once.
func TestS3Store_Operations_ContextEnds(t *testing.T) {
	t.Parallel()

	cancelled := func() (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		return ctx, func() {}
	}
	expired := func() (context.Context, context.CancelFunc) {
		return context.WithDeadline(context.Background(), time.Unix(1, 0))
	}

	ops := map[string]func(context.Context, *s3store.Store) error{
		"get": func(ctx context.Context, s *s3store.Store) error {
			_, err := s.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 10})
			if err != nil {
				return fmt.Errorf("get: %w", err)
			}

			return nil
		},
		opList: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.List(ctx, objectstore.ListRequest{})
			if err != nil {
				return fmt.Errorf("list: %w", err)
			}

			return nil
		},
		opHead: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.Head(ctx, "k")
			if err != nil {
				return fmt.Errorf("head: %w", err)
			}

			return nil
		},
	}

	causes := []struct {
		ctx  func() (context.Context, context.CancelFunc)
		want error
		name string
	}{
		{name: "cancelled", ctx: cancelled, want: context.Canceled},
		{name: "deadline passed", ctx: expired, want: context.DeadlineExceeded},
	}

	for opName, call := range ops {
		for _, cause := range causes {
			t.Run(opName+"/"+cause.name, func(t *testing.T) {
				t.Parallel()

				ctx, cancel := cause.ctx()
				defer cancel()

				transport := &scriptedTransport{steps: attempts3(okAnswer(helloBody))}

				err := call(ctx, storeOn(t, transport))
				require.ErrorIs(t, err, cause.want)

				var fetchErr *objectstore.FetchError

				require.ErrorAs(t, err, &fetchErr)
				assert.True(t, fetchErr.Retryable)
				assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
				assert.LessOrEqual(t, len(transport.requests()), 1)
			})
		}
	}
}

// TestS3Store_Get_ConditionalRead: a read with the ETag of the copy is answered 304 (not modified, the body is not
// sent), and a changed object is sent whole with its new ETag.
func TestS3Store_Get_ConditionalRead(t *testing.T) {
	t.Parallel()

	fake := newFakeS3()
	fake.put(flagsA, "v1")

	store := storeOn(t, fake)
	ctx := t.Context()

	first, err := store.Get(ctx, objectstore.GetRequest{Key: flagsA, Limit: 100})
	require.NoError(t, err)
	assert.Equal(t, "v1", string(first.Bytes))

	_, err = store.Get(ctx, objectstore.GetRequest{Key: flagsA, ETag: first.ETag, Limit: 100})
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	fake.put(flagsA, "v22")

	second, err := store.Get(ctx, objectstore.GetRequest{Key: flagsA, ETag: first.ETag, Limit: 100})
	require.NoError(t, err)
	assert.Equal(t, "v22", string(second.Bytes))
	assert.NotEqual(t, first.ETag, second.ETag)

	reqs := fake.requests()
	require.Len(t, reqs, 3)
	assert.Empty(t, reqs[0].IfNoneMatch, "the first read is unconditional")
	assert.Equal(t, first.ETag, reqs[1].IfNoneMatch)
	assert.Equal(t, first.ETag, reqs[2].IfNoneMatch)
}

// TestS3Store_Get_SizeCap: an object over the limit is refused (the limit is the one of the request), with the
// Content-Length the service gave.
func TestS3Store_Get_SizeCap(t *testing.T) {
	t.Parallel()

	fake := newFakeS3()
	fake.put("big", strings.Repeat("x", 64))

	store := storeOn(t, fake)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "big", Limit: 63})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: "big", Limit: 64})
	require.NoError(t, err)
	assert.Len(t, got.Bytes, 64)
}

// tally is a [connection.RequestObserver] that counts the attempts by operation and result.
type tally struct {
	counts map[string]int
	mu     sync.Mutex
}

func newTally() *tally { return &tally{counts: map[string]int{}} }

func (t *tally) Observe(_, operation, result string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.counts[operation+"/"+result]++
}

func (t *tally) count(operation, result string) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.counts[operation+"/"+result]
}

// known is what a poller remembers of an object between passes.
type known struct{ marker, etag string }

// poll is one pass of the list-based design on a store: every page of the listing, then one conditional GetObject
// for each object whose marker moved. It returns the keys it read.
func poll(ctx context.Context, store *s3store.Store, seen map[string]known) ([]string, error) {
	var (
		read  []string
		token string
	)

	for {
		page, err := store.List(ctx, objectstore.ListRequest{Prefix: listPrefix, Token: token})
		if err != nil {
			return nil, fmt.Errorf("list: %w", err)
		}

		for _, entry := range page.Entries {
			if seen[entry.Key].marker == entry.Marker {
				continue
			}

			obj, getErr := store.Get(
				ctx,
				objectstore.GetRequest{Key: entry.Key, ETag: seen[entry.Key].etag, Limit: 1024},
			)
			if getErr != nil {
				return nil, fmt.Errorf("get %s: %w", entry.Key, getErr)
			}

			seen[entry.Key] = known{marker: entry.Marker, etag: obj.ETag}
			read = append(read, entry.Key)
		}

		if page.Next == "" {
			return read, nil
		}

		token = page.Next
	}
}

// seedKnown makes the poller remember every object of the bucket, as after a first pass.
func seedKnown(t *testing.T, store *s3store.Store, fake *fakeS3) map[string]known {
	t.Helper()

	seen := map[string]known{}
	token := ""

	for {
		page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix, Token: token})
		require.NoError(t, err)

		for _, entry := range page.Entries {
			seen[entry.Key] = known{marker: entry.Marker, etag: fake.objects[entry.Key].etag}
		}

		if page.Next == "" {
			return seen
		}

		token = page.Next
	}
}

// TestS3Store_RequestBudget pins the S3 cost of one pass of the list-based design: one ListObjectsV2 for each 1,000
// keys (at least one), and one GetObject only for each changed object. A pass over unchanged objects costs exactly
// its listing pages and no read. The requests are counted on the wire and in the observer behind
// semaphore_s3_requests_total, which must agree.
func TestS3Store_RequestBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		keys            int
		wantUnchanged   int // listing pages of an unchanged pass: the whole budget
		wantOneChange   int // the same pages, plus one read
		changedKeyIndex int
	}{
		{name: "0 keys: an unchanged pass is 1 list, 0 gets", keys: 0, wantUnchanged: 1, wantOneChange: 1},
		{name: "1000 keys: an unchanged pass is 1 list, 0 gets", keys: 1000, wantUnchanged: 1, wantOneChange: 1,
			changedKeyIndex: 999},
		{name: "1001 keys: an unchanged pass is 2 lists, 0 gets", keys: 1001, wantUnchanged: 2, wantOneChange: 2,
			changedKeyIndex: 1000},
		{name: "2500 keys: an unchanged pass is 3 lists, 0 gets", keys: 2500, wantUnchanged: 3, wantOneChange: 3,
			changedKeyIndex: 1500},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := fakeWithKeys(tt.keys)
			obs := newTally()
			store := storeOn(t, fake, connection.WithObserver(obs))
			seen := seedKnown(t, store, fake)

			before := fake.counts()
			okLists, okGets := obs.count(connection.OperationList, connection.ResultOK),
				obs.count(connection.OperationGet, connection.ResultOK)

			read, err := poll(t.Context(), store, seen)
			require.NoError(t, err)
			assert.Empty(t, read, "nothing changed: nothing is read")

			after := fake.counts()
			assert.Equal(t, tt.wantUnchanged, after.lists-before.lists, "unchanged pass: listing pages")
			assert.Zero(t, after.gets-before.gets, "unchanged pass: no GetObject")
			assert.Zero(t, after.heads-before.heads, "unchanged pass: no HeadObject")
			assert.Equal(t, tt.wantUnchanged, obs.count(connection.OperationList, connection.ResultOK)-okLists)
			assert.Equal(t, okGets, obs.count(connection.OperationGet, connection.ResultOK))

			if tt.keys == 0 {
				return
			}

			changed := fmt.Sprintf("sets/%05d.yaml", tt.changedKeyIndex)
			fake.put(changed, "changed")

			before = fake.counts()

			read, err = poll(t.Context(), store, seen)
			require.NoError(t, err)
			assert.Equal(t, []string{changed}, read)

			after = fake.counts()
			assert.Equal(t, tt.wantOneChange, after.lists-before.lists, "one change: listing pages")
			assert.Equal(t, 1, after.gets-before.gets, "one change: exactly one GetObject")

			var last seenRequest

			for _, req := range fake.requests() {
				if req.Path == "/"+s3Bucket+"/"+changed {
					last = req
				}
			}

			assert.Equal(t, http.MethodGet, last.Method)
			assert.NotEmpty(t, last.IfNoneMatch, "the read of a known object is conditional")
		})
	}
}

// TestS3Store_RequestBudget_NotModifiedIsOneRequest: a conditional read of an unchanged object is one GetObject,
// counted as not_modified (never as an error).
func TestS3Store_RequestBudget_NotModifiedIsOneRequest(t *testing.T) {
	t.Parallel()

	fake := newFakeS3()
	fake.put(flagsA, "v1")

	obs := newTally()
	store := storeOn(t, fake, connection.WithObserver(obs))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: flagsA, Limit: 100})
	require.NoError(t, err)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: flagsA, ETag: obj.ETag, Limit: 100})
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	assert.Equal(t, 2, fake.counts().gets)
	assert.Equal(t, 1, obs.count(connection.OperationGet, connection.ResultOK))
	assert.Equal(t, 1, obs.count(connection.OperationGet, connection.ResultNotModified))
	assert.Zero(t, obs.count(connection.OperationGet, connection.ResultError))
}
