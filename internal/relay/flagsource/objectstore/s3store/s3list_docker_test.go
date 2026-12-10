//go:build docker

package s3store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// connControl is the name of the connection of the S3 tests.
// The listing of an S3 prefix pages through the whole bucket, sorted, with the token of each page.
const connControl = "control"

func TestS3Store_List(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "list")

	const keys = 1100

	for i := range keys {
		srv.PutObject(t, bucket, fmt.Sprintf("sets/%05d.yaml", i), []byte("x"))
	}

	srv.PutObject(t, bucket, "other/a.yaml", []byte("x"))

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey()),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey()),
		},
	}))

	store := s3store.New(fac, connControl, bucket)

	// the default page is the largest page of S3: the listing continues with the token of the page before
	first, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.NoError(t, err)
	require.Len(t, first.Entries, objectstore.MaxPage)
	assert.Equal(t, "sets/00000.yaml", first.Entries[0].Key)
	assert.EqualValues(t, 1, first.Entries[0].Size)
	assert.NotEmpty(t, first.Entries[0].Marker)
	assert.NotEmpty(t, first.Next)

	second, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix, Token: first.Next})
	require.NoError(t, err)
	require.Len(t, second.Entries, keys-objectstore.MaxPage)
	assert.Equal(t, "sets/01099.yaml", second.Entries[len(second.Entries)-1].Key)
	assert.Empty(t, second.Next)

	// a smaller page, and every key once
	all := storetest.ListAll(t, store, listPrefix, 300)
	require.Len(t, all, keys)

	none, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "nothing/", Limit: 10})
	require.NoError(t, err)
	assert.Empty(t, none.Entries)
	assert.Empty(t, none.Next)
}

// Head gives the entry that List gives for the key (marker, size, time) with one HeadObject, and a missing key is
// not found.
func TestS3Store_Head(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "head")
	srv.PutObject(t, bucket, "flags/a.yaml", []byte("abc"))

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey()),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey()),
		},
	}))

	store := s3store.New(fac, connControl, bucket)
	assert.True(t, store.CanHead())

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: flagsFolder})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)

	got, err := store.Head(t.Context(), "flags/a.yaml")
	require.NoError(t, err)
	assert.Equal(t, page.Entries[0], got)

	_, err = store.Head(t.Context(), "flags/missing.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}

// With the delimiter the listing has the keys of the folder only, and the sub-folders are not listed or entered.
func TestS3Store_List_Delimiter(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "delimiter")

	for _, key := range []string{flagsTop, flagsA, flagsB, flagsC, flagsD} {
		srv.PutObject(t, bucket, key, []byte("x"))
	}

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey()),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey()),
		},
	}))

	store := s3store.New(fac, connControl, bucket)

	tests := []struct {
		name      string
		prefix    string
		delimiter string
		wantKeys  []string
	}{
		{name: "a folder", prefix: flagsFolder, delimiter: "/", wantKeys: []string{flagsA, flagsB}},
		{name: "the bucket root", delimiter: "/", wantKeys: []string{flagsTop}},
		{
			name: "no delimiter is recursive", prefix: flagsFolder,
			wantKeys: []string{flagsA, flagsB, flagsC, flagsD},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: tt.prefix, Delimiter: tt.delimiter})
			require.NoError(t, err)

			keys := make([]string, 0, len(page.Entries))
			for _, item := range page.Entries {
				keys = append(keys, item.Key)
			}

			assert.Equal(t, tt.wantKeys, keys)
		})
	}
}

// A missing bucket: a HEAD can only say not found (it has no body), a list names the bucket and is a store error.
func TestS3Store_MissingBucket(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)

	fac := connection.New()
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: "no-such-bucket", PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey()),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey()),
		},
	}))

	store := s3store.New(fac, connControl, "no-such-bucket")

	_, err := store.Head(t.Context(), "flags/a.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: "flags/a.yaml", Limit: 1})
	require.Error(t, err)
	require.NotErrorIs(t, err, objectstore.ErrNotFound)

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
}

// The keys and bodies the docker tests of the store use.
const (
	flagsFolder = "flags/"
	flagsTop    = "top.yaml"
	flagsB      = "flags/b.yaml"
	flagsC      = "flags/sub/c.yaml"
	flagsD      = "flags/sub/deep/d.yaml"
)

// faultTransport answers the faults of the suite itself (the emulator has no permissions and no failures) and
// holds the requests of a key that hangs; every other request goes to the emulator.
type faultTransport struct {
	next      http.RoundTripper
	faults    map[string]storetest.Fault
	hangs     map[string]*storetest.Hang
	bodyHangs map[string]*storetest.Hang
	mu        sync.Mutex
}

// bodyPassed is the part of a body a stalled read still gets.
const bodyPassed = 1024

// stallingBody lets the first bytes through and then holds the reader until its context ends.
type stallingBody struct {
	io.ReadCloser

	ctx    context.Context //nolint:containedctx // the context of the request the body belongs to
	hang   *storetest.Hang
	passed int
}

func (b *stallingBody) Read(buf []byte) (int, error) {
	if b.passed >= bodyPassed {
		err := b.hang.Block(b.ctx)
		if err != nil {
			return 0, fmt.Errorf("block: %w", err)
		}

		got, callErr := b.ReadCloser.Read(buf)
		if errors.Is(callErr, io.EOF) {
			return got, io.EOF
		}

		if callErr != nil {
			return got, fmt.Errorf("read: %w", callErr)
		}

		return got, nil
	}

	read, err := b.ReadCloser.Read(buf[:min(len(buf), bodyPassed-b.passed)])
	b.passed += read

	if errors.Is(err, io.EOF) {
		return read, io.EOF
	}

	if err != nil {
		return read, fmt.Errorf("read: %w", err)
	}

	return read, nil
}

func (f *faultTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	fault, hang, bodyHang := f.faults[req.URL.Path], f.hangs[req.URL.Path], f.bodyHangs[req.URL.Path]
	f.mu.Unlock()

	if hang != nil {
		err := hang.Block(req.Context())
		if err != nil {
			return nil, fmt.Errorf("block: %w", err)
		}
	}

	switch fault {
	case storetest.FaultDenied:
		return xmlAnswer(req, http.StatusForbidden, deniedXML), nil
	case storetest.FaultTransient:
		return xmlAnswer(req, http.StatusInternalServerError, internalXML), nil
	case storetest.FaultThrottled:
		return xmlAnswer(req, http.StatusServiceUnavailable, slowDownXML), nil
	case storetest.FaultNone:
	}

	resp, err := f.next.RoundTrip(req)
	if err != nil || bodyHang == nil || resp.StatusCode != http.StatusOK {
		if err != nil {
			return resp, fmt.Errorf("round trip: %w", err)
		}

		return resp, nil
	}

	resp.Body = &stallingBody{ReadCloser: resp.Body, ctx: req.Context(), hang: bodyHang}

	return resp, nil
}

func xmlAnswer(req *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status, Status: strconv.Itoa(status) + " " + http.StatusText(status),
		Header:        http.Header{"Content-Type": {"application/xml"}, "Content-Length": {strconv.Itoa(len(body))}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)), Request: req,
	}
}

// s3Backend arranges objects in a bucket of the emulator.
type s3Backend struct {
	ctxTB     testing.TB
	client    *s3.Client
	transport *faultTransport
	bucket    string
}

var _ storetest.Backend = (*s3Backend)(nil)

func (b *s3Backend) Put(key string, content []byte) error {
	_, err := b.client.PutObject(b.ctxTB.Context(), &s3.PutObjectInput{
		Bucket: aws.String(b.bucket), Key: aws.String(key), Body: bytes.NewReader(content),
	})
	if err != nil {
		return fmt.Errorf("put object: %w", err)
	}

	return nil
}

func (b *s3Backend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *s3Backend) Delete(key string) error {
	_, err := b.client.DeleteObject(b.ctxTB.Context(), &s3.DeleteObjectInput{
		Bucket: aws.String(b.bucket), Key: aws.String(key),
	})
	if err != nil {
		return fmt.Errorf("delete object: %w", err)
	}

	return nil
}

func (b *s3Backend) Fail(key string, fault storetest.Fault) error {
	b.transport.mu.Lock()
	defer b.transport.mu.Unlock()

	b.transport.faults[b.path(key)] = fault

	return nil
}

func (b *s3Backend) HangBody(key string) (*storetest.Hang, error) {
	hang := storetest.NewHang()

	b.transport.mu.Lock()
	b.transport.bodyHangs[b.path(key)] = hang
	b.transport.mu.Unlock()

	return hang, nil
}

func (b *s3Backend) PutVersion(key string, content []byte) (string, error) {
	out, err := b.client.PutObject(b.ctxTB.Context(), &s3.PutObjectInput{
		Bucket: aws.String(b.bucket), Key: aws.String(key), Body: bytes.NewReader(content),
	})
	if err != nil {
		return "", fmt.Errorf("put object: %w", err)
	}

	return aws.ToString(out.VersionId), nil
}

func (b *s3Backend) Hang(key string) (*storetest.Hang, error) {
	hang := storetest.NewHang()

	b.transport.mu.Lock()
	b.transport.hangs[b.path(key)] = hang
	b.transport.mu.Unlock()

	return hang, nil
}

// path is the URL path of a key, which names the key in the transport.
func (b *s3Backend) path(key string) string { return "/" + b.bucket + "/" + key }

// s3Waivers is what the S3 store does not offer.
func s3Waivers() storetest.Waivers {
	return storetest.NewWaivers().
		With(storetest.CapKeyValidation, "S3 keys are opaque strings; the reader validates them")
}

func s3Fixture(t *testing.T) storetest.Fixture {
	t.Helper()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "conf")
	transport := &faultTransport{
		next:      testclient.New(t).Transport,
		faults:    map[string]storetest.Fault{},
		hangs:     map[string]*storetest.Hang{},
		bodyHangs: map[string]*storetest.Hang{},
	}

	fac := connection.New(connection.WithRoundTripper(transport))
	require.NoError(t, fac.Set(connControl, &connection.S3Spec{
		Endpoint: srv.Endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey()),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey()),
		},
		// one attempt: a fault answers every attempt, and the SDK would wait between them
		Retry: connection.Retry{MaxAttempts: 1, MaxBackoff: time.Millisecond},
	}))

	client := srv.S3Client(t)
	_, err := client.PutBucketVersioning(t.Context(), &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	require.NoError(t, err)

	return storetest.Fixture{
		Store:       s3store.New(fac, connControl, bucket),
		Backend:     &s3Backend{client: client, transport: transport, bucket: bucket, ctxTB: t},
		Unsupported: s3Waivers(),
	}
}

func TestConformance_S3Store(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "s3", s3Waivers(), s3Fixture)

	assert.Equal(t, map[string]string{
		storetest.CaseKeyRefusal: "key-validation: S3 keys are opaque strings; the reader validates them",
	}, report.Unsupported)
	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
}

// The contract of a lister, on the S3 store. The store has no prefix of its own: the prefix is in the request.
func TestConformance_S3Lister(t *testing.T) {
	t.Parallel()

	storetest.RunLister(t, "s3", func(t *testing.T) storetest.ListerFixture {
		t.Helper()

		fix := s3Fixture(t)
		store, ok := fix.Store.(*s3store.Store)
		require.True(t, ok)

		return storetest.ListerFixture{Store: store, Lister: store, Backend: fix.Backend}
	})
}
