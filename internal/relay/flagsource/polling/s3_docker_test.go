//go:build docker

package polling_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	connCtl  = "ctl"
	connObjs = "objs"
)

func s3Spec(endpoint, bucket string) *connection.S3Spec {
	return &connection.S3Spec{
		Endpoint: endpoint, Region: gopherstack.Region, Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: secret.New(gopherstack.AccessKey),
			SecretAccessKey: secret.New(gopherstack.SecretKey),
		},
	}
}

// Two connections on two emulators, with a bucket of the same name: the flag set file is on the first, the flag file
// it names is on the second connection. Each store also holds, under the key of the file that lives on the other, other
// bytes of the same length, so a file read from the wrong store is told by its bytes. The pages of the listing, the
// marker and the conditional read go through the real S3 client.
func TestSource_Poll_S3SecondConnectionWithTheSameBucketName(t *testing.T) {
	t.Parallel()

	srvControl := gopherstack.Connect(t)

	srvObjects, err := gopherstack.StartIsolated(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, srvObjects.Terminate()) })

	require.NotEqual(t, srvControl.Endpoint, srvObjects.Endpoint, "two distinct emulators")

	bucket := srvControl.CreateBucket(t, "poll")
	_, err = srvObjects.S3Client(t).CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	want, decoy := flagFile(1), string(bytes.Repeat([]byte("x"), len(flagFile(1))))

	setFile := "flags:\n  - {connection: " + connObjs + ", key: " + fileA + "}\n"

	srvControl.PutObject(t, bucket, setsPrefix+"a.yaml", []byte(setFile))
	srvControl.PutObject(t, bucket, fileA, []byte(decoy))
	srvObjects.PutObject(t, bucket, fileA, []byte(want))

	fac := connection.New()
	require.NoError(t, fac.Replace(map[string]connection.Spec{
		connCtl: s3Spec(srvControl.Endpoint, bucket), connObjs: s3Spec(srvObjects.Endpoint, bucket),
	}))

	ctl := s3store.New(fac, connCtl, bucket)
	objs := s3store.New(fac, connObjs, bucket)

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			connCtl: {Store: ctl, Lister: ctl}, connObjs: {Store: objs, Lister: objs},
		},
		Sources: []polling.SourceSpec{{Connection: connCtl, Prefix: setsPrefix}},
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	require.Len(t, events[0].Files, 1)

	assert.Equal(t, flagsource.Ref{Connection: connObjs, Key: fileA}, events[0].Files[0].Ref)
	assert.Equal(t, want, string(events[0].Files[0].Bytes), "from the second connection, not the decoy of the first")

	// a quiet pass: the flag set file is not read again, and the flag file is asked for with its tag
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
}

// countingLister counts the requests that reach the S3 client, and forwards every method of the lister.
type countingLister struct {
	*s3store.Store

	lists, heads atomic.Int64
}

func (c *countingLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	c.lists.Add(1)

	got, err := c.Store.List(ctx, req)
	if err != nil {
		return got, fmt.Errorf("list: %w", err)
	}

	return got, nil
}

func (c *countingLister) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	c.heads.Add(1)

	got, err := c.Store.Head(ctx, key)
	if err != nil {
		return got, fmt.Errorf("head: %w", err)
	}

	return got, nil
}

// Flag files outside the prefix of the source, on a real S3 client: ten files in one folder are one listing, and
// the one file of another folder is one HeadObject. An unchanged pass reads nothing.
func TestSource_Poll_S3FlagFilesOutsideTheSource_RequestsPerPass(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "folders")

	var setFile strings.Builder

	_, _ = setFile.WriteString("apiKeys: [key-s]\nflags:\n")

	for i := range 10 {
		key := fmt.Sprintf("flags/f-%02d.yaml", i)
		srv.PutObject(t, bucket, key, []byte(flagFile(i+1)))

		_, _ = setFile.WriteString("  - {key: " + key + "}\n")
	}

	srv.PutObject(t, bucket, "elsewhere/one.yaml", []byte(flagFile(99)))

	_, _ = setFile.WriteString("  - {key: elsewhere/one.yaml}\n")

	srv.PutObject(t, bucket, setsPrefix+"s.yaml", []byte(setFile.String()))

	fac := connection.New()
	require.NoError(t, fac.Replace(map[string]connection.Spec{connCtl: s3Spec(srv.Endpoint, bucket)}))

	store := &countingLister{Store: s3store.New(fac, connCtl, bucket)}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{connCtl: {Store: store, Lister: store}},
		Sources:  []polling.SourceSpec{{Connection: connCtl, Prefix: setsPrefix}},
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	require.Len(t, events[0].Files, 11)

	for _, file := range events[0].Files {
		assert.False(t, file.Modified.IsZero(), "the date is the one of the store, from a listing or a HeadObject")
	}

	store.lists.Store(0)
	store.heads.Store(0)

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.EqualValues(t, 2, store.lists.Load(), "the source, and the folder of the ten files")
	assert.EqualValues(t, 1, store.heads.Load(), "and one HeadObject for the file alone in its folder")
}

// A flag file in a bucket that does not exist: the HEAD says only "not found", the confirming list names the bucket,
// so the flag set file is unreadable with a store error, not told that the file is missing.
func TestSource_Poll_S3MissingBucketIsAStoreError(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "ctl-missing")

	srv.PutObject(t, bucket, setsPrefix+"a.yaml", []byte("flags:\n  - {connection: "+connObjs+", key: "+fileA+"}\n"))

	fac := connection.New()
	require.NoError(t, fac.Replace(map[string]connection.Spec{
		connCtl: s3Spec(srv.Endpoint, bucket), connObjs: s3Spec(srv.Endpoint, "no-such-bucket"),
	}))

	ctl := s3store.New(fac, connCtl, bucket)
	objs := &countingLister{Store: s3store.New(fac, connObjs, "no-such-bucket")}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			connCtl: {Store: ctl, Lister: ctl}, connObjs: {Store: objs, Lister: objs},
		},
		Sources: []polling.SourceSpec{{Connection: connCtl, Prefix: setsPrefix}},
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.NotEqual(t, flagsource.ReasonNotFound, events[0].Reason)
	assert.EqualValues(t, 1, objs.heads.Load())
	assert.EqualValues(t, 1, objs.lists.Load(), "the confirming list")
}

// A steady-state pass (nothing changed) on a real S3 client with tracing on makes a number of spans that grows with
// the number of flag files: the numbers are in the docs ("What is traced"). The pass is the one trace of its spans.
func TestSource_Poll_S3SpanVolumeOfASteadyPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		files     int
		wantSpans int
		// spread puts each flag file in a folder of its own: a pass asks for each of them (a HeadObject) instead of
		// listing the one folder they share.
		spread bool
	}{
		{name: "one flag file in one folder", files: 1, wantSpans: 23},
		{name: "ten flag files in one folder", files: 10, wantSpans: 23},
		{name: "one flag file in a folder of its own", files: 1, spread: true, wantSpans: 23},
		{name: "ten flag files, each in a folder of its own", files: 10, spread: true, wantSpans: 122},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			srv := gopherstack.Connect(t)
			bucket := srv.CreateBucket(t, "volume")

			var setFile strings.Builder

			setFile.WriteString("apiKeys: [key-s]\nflags:\n")

			for i := range tt.files {
				key := fmt.Sprintf("flags/f-%02d.yaml", i)
				if tt.spread {
					key = fmt.Sprintf("folder-%02d/f.yaml", i)
				}

				srv.PutObject(t, bucket, key, []byte(flagFile(i+1)))

				setFile.WriteString("  - {key: " + key + "}\n")
			}

			srv.PutObject(t, bucket, setsPrefix+"s.yaml", []byte(setFile.String()))

			providers := tracing.New(provider, nil, nil)
			fac := connection.New(connection.WithTracing(providers))
			require.NoError(t, fac.Replace(map[string]connection.Spec{connCtl: s3Spec(srv.Endpoint, bucket)}))

			store := s3store.New(fac, connCtl, bucket)

			src, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connCtl: {Store: store, Lister: store}},
				Sources:  []polling.SourceSpec{{Connection: connCtl, Prefix: setsPrefix}},
				Tracing:  providers,
			})
			require.NoError(t, err)

			_, err = pass(t, src)
			require.NoError(t, err)

			before := len(sink.Ended())

			_, err = pass(t, src)
			require.NoError(t, err)

			got := len(sink.Ended()) - before
			assert.Equal(t, tt.wantSpans, got)
		})
	}
}
