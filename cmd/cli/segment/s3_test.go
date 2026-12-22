package segment_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const (
	s3Bootstrap = `version: 2
connections:
  fast: {type: valkey, addresses: ["127.0.0.1:6380"]}
  src: {type: s3, region: us-east-1, bucket: bkt}
`
	cmdSync     = "sync"
	flagOnce    = "--once"
	flagSrcCon  = "--source-connection"
	urlIDs      = "s3://bkt/ids/list.txt"
	urlPrefix   = "s3://bkt/ids/"
	keyList     = "ids/list.txt"
	fileS3      = "s3.yaml"
	wantSwapped = "swapped: true"
	fileIDs     = "ids.txt"
	sourceKey   = liveKey + ":import:source"
)

// errCut is the failure of a read that was cut.
var errCut = errors.New("the read was cut")

// fakeS3 is an in-memory bucket behind the S3 client interface of the source.
type fakeS3 struct {
	objs  map[string][]byte
	gzip  map[string]bool
	cut   map[string]bool // the body of the object is read up to its end, then the read fails
	calls []string
	mu    sync.Mutex
}

// cutReader fails every read with errCut: what follows the data of a body that breaks.
type cutReader struct{}

type badTokenS3 struct {
	pages []s3.ListObjectsV2Output
	calls int
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objs: map[string][]byte{}, gzip: map[string]bool{}, cut: map[string]bool{}}
}

func (f *fakeS3) HeadObject(
	_ context.Context, input *s3.HeadObjectInput, _ ...func(*s3.Options),
) (*s3.HeadObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, "HEAD "+*input.Key)

	if _, ok := f.objs[*input.Key]; !ok {
		return nil, &types.NotFound{}
	}

	return &s3.HeadObjectOutput{
		ETag:          etagPtr(f.objs[*input.Key]),
		ContentLength: aws.Int64(int64(len(f.objs[*input.Key]))),
	}, nil
}

func (f *fakeS3) GetObject(
	_ context.Context, input *s3.GetObjectInput, _ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, "GET "+*input.Key)

	data, ok := f.objs[*input.Key]

	switch {
	case !ok:
		return nil, &types.NoSuchKey{}
	case input.IfMatch != nil && *input.IfMatch != *etagPtr(f.objs[*input.Key]):
		return nil, &smithy.GenericAPIError{Code: "PreconditionFailed", Message: "changed"}
	}

	var body io.Reader = bytes.NewReader(data)
	if f.cut[*input.Key] {
		body = io.MultiReader(body, cutReader{})
	}

	out := &s3.GetObjectOutput{Body: io.NopCloser(body), ContentLength: aws.Int64(int64(len(data)))}
	if f.gzip[*input.Key] {
		out.ContentEncoding = aws.String("gzip")
	}

	return out, nil
}

func (f *fakeS3) ListObjectsV2(
	_ context.Context, input *s3.ListObjectsV2Input, _ ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, "LIST "+*input.Prefix)

	after := aws.ToString(input.ContinuationToken)
	out := &s3.ListObjectsV2Output{}

	for _, key := range slices.Sorted(maps.Keys(f.objs)) {
		if !strings.HasPrefix(key, *input.Prefix) || key <= after {
			continue
		}

		if len(out.Contents) == 2 {
			out.IsTruncated = aws.Bool(true)
			out.NextContinuationToken = out.Contents[1].Key

			break
		}

		out.Contents = append(out.Contents, types.Object{
			Key: aws.String(key), ETag: etagPtr(f.objs[key]), Size: aws.Int64(int64(len(f.objs[key]))),
		})
	}

	return out, nil
}

func (cutReader) Read([]byte) (int, error) { return 0, errCut }

func etagPtr(data []byte) *string { return aws.String(`"` + string(data) + `"`) }

func (f *fakeS3) put(key, data string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.objs[key] = []byte(data)
}

func s3Files() map[string]string {
	all := files()
	all[fileS3] = s3Bootstrap
	all["none.yaml"] = bareDoc
	all["two.yaml"] = s3Bootstrap + "  other: {type: s3, region: us-east-1, bucket: other}\n"

	return all
}

func runS3(
	t *testing.T, store *admintest.Fake, client segment.S3Client, all map[string]string, args ...string,
) *outcome {
	t.Helper()

	return runS3Mem(t, store, segmentstest.NewMemory(), client, all, args...)
}

// runS3Mem is runS3 with the writer double of the caller, so that the metadata of the segment lives from one run to the
// next (as it does on a server): a fingerprint counts only for the version that the metadata has.
func runS3Mem(
	t *testing.T, store *admintest.Fake, mem *segmentstest.Memory, client segment.S3Client, all map[string]string,
	args ...string,
) *outcome {
	t.Helper()

	var out, errOut bytes.Buffer

	deps := segment.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile: func(name string) ([]byte, error) {
			if body, ok := all[name]; ok {
				return []byte(body), nil
			}

			return nil, io.ErrUnexpectedEOF
		},
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			return backendOf(store, mem), nil
		},
		NewS3: func(context.Context, *connection.S3Spec, string) (segment.S3Client, error) { return client, nil },
	}

	err := segment.Run(t.Context(), args, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

// runS3Real runs a command with the real connection factory (nil NewS3).
func runS3Real(t *testing.T, store *admintest.Fake, all map[string]string, args ...string) *outcome {
	t.Helper()

	var out, errOut bytes.Buffer

	deps := segment.Deps{
		LookupEnv: func(name string) (string, bool) {
			if name == "K" {
				return "k", true
			}

			return "", false
		},
		ReadFile: func(name string) ([]byte, error) {
			if body, ok := all[name]; ok {
				return []byte(body), nil
			}

			return nil, io.ErrUnexpectedEOF
		},
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			return backendOf(store, segmentstest.NewMemory()), nil
		},
	}

	err := segment.Run(t.Context(), args, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

func s3Common(config string) []string {
	return []string{flagConfig, config, flagSegments, segmentsFile, flagSegment, segVIP}
}

// TestRun_s3Source covers import and sync from objects, and the resolution of the connection of the source.
func TestRun_s3Source(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		config      string
		extra       []string
		args        []string
		wantOut     []string
		wantMembers []string
		wantCode    int
		wantRecord  bool
	}{
		{
			name:   "import of one object",
			config: fileS3,
			args:   []string{cmdImport, flagFrom, urlIDs},
			wantOut: []string{
				"read: 2",
				wantAdded2,
				wantSwapped,
			},
			wantMembers: []string{"a", "b"},
			wantRecord:  true,
		},
		{
			name: "import of a prefix", config: fileS3, args: []string{cmdImport, flagFrom, urlPrefix},
			wantOut: []string{"read: 4", "added: 4"}, wantMembers: []string{"a", "b", "c", "d"}, wantRecord: true,
		},
		{
			name: "import with a source connection by name", config: "two.yaml",
			args:    []string{cmdImport, flagFrom, urlIDs, flagSrcCon, "src"},
			wantOut: []string{wantAdded2}, wantMembers: []string{"a", "b"}, wantRecord: true,
		},
		{
			name: "import with two s3 connections and no name", config: "two.yaml",
			args: []string{cmdImport, flagFrom, urlIDs}, wantErr: segment.ErrSourceConnection,
			wantCode: helper.ExitInvalid, wantMembers: []string{memberOld},
		},
		{
			name: "import with no s3 connection", config: "none.yaml",
			args: []string{cmdImport, flagFrom, urlIDs}, wantErr: segment.ErrSourceConnection,
			wantCode: helper.ExitInvalid,
		},
		{
			name: "import with a connection that is not s3", config: fileS3,
			args:    []string{cmdImport, flagFrom, urlIDs, flagSrcCon, "fast"},
			wantErr: segment.ErrSourceConnection, wantCode: helper.ExitInvalid,
		},
		{
			name: "import of another bucket", config: fileS3,
			args:    []string{cmdImport, flagFrom, "s3://elsewhere/ids/list.txt"},
			wantErr: segment.ErrSourceConnection, wantCode: helper.ExitInvalid,
		},
		{
			name: "import of an url that is not s3", config: fileS3,
			args:    []string{cmdImport, flagFrom, "s3://"},
			wantErr: segmentadmin.ErrObjectURL, wantCode: helper.ExitInvalid,
		},
		{
			name: "import of a missing object", config: fileS3,
			args:    []string{cmdImport, flagFrom, "s3://bkt/ids/none.txt"},
			wantErr: segmentadmin.ErrObjectMissing, wantCode: helper.ExitFailure, wantMembers: []string{memberOld},
		},
		{
			name: "import of too many objects", config: fileS3,
			args:    []string{cmdImport, flagFrom, urlPrefix, "--max-objects", "1"},
			wantErr: segmentadmin.ErrTooManyObjects, wantCode: helper.ExitInvalid, wantMembers: []string{memberOld},
		},
		{
			name: "sync once imports a changed source", config: fileS3,
			args: []string{cmdSync, flagFrom, urlIDs, flagOnce}, wantMembers: []string{"a", "b"}, wantRecord: true,
		},
		{
			name: "sync once of a source that is not s3", config: fileS3,
			args:    []string{cmdSync, flagFrom, fileIDs, flagOnce},
			wantErr: segmentadmin.ErrObjectURL, wantCode: helper.ExitFailure,
		},
		{
			name: "sync of an interval of 48 hours", config: fileS3,
			args:    []string{cmdSync, flagFrom, urlIDs, "--interval", "48h"},
			wantErr: segmentadmin.ErrBadOptions, wantCode: helper.ExitInvalid, wantMembers: []string{memberOld},
		},
		{
			name: "sync once of a source that is empty", config: fileS3,
			args:    []string{cmdSync, flagFrom, "s3://bkt/nothing/", flagOnce},
			wantErr: segmentadmin.ErrEmptyInput, wantCode: helper.ExitInvalid, wantMembers: []string{memberOld},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, client := admintest.New(), newFakeS3()
			_, err := store.Seed(t.Context(), liveKey, []string{memberOld}, 0)
			require.NoError(t, err)

			client.put(keyList, "a\nb\n")
			client.put("ids/more.txt", "c\nd\n")

			args := append(slices.Clone(tt.args), s3Common(tt.config)...)
			got := runS3(t, store, client, s3Files(), args...)

			if tt.wantErr != nil {
				require.ErrorIs(t, got.err, tt.wantErr)
				assert.Equal(t, tt.wantCode, helper.ExitCodeOf(got.err))
			} else {
				require.NoError(t, got.err)
			}

			for _, want := range tt.wantOut {
				assert.Contains(t, got.stdout, want)
			}

			if tt.wantMembers != nil {
				assert.Equal(t, tt.wantMembers, store.Members(liveKey))
			}

			_, found, valueErr := store.Value(t.Context(), sourceKey)
			require.NoError(t, valueErr)
			assert.Equal(t, tt.wantRecord, found)
		})
	}
}

// TestRun_syncOnce checks the rounds of sync --once: a second run of an unchanged source writes nothing, a replaced
// object is imported, and a failing source is the exit code of the command.
func TestRun_syncOnce(t *testing.T) {
	t.Parallel()

	store, client, mem := admintest.New(), newFakeS3(), segmentstest.NewMemory()
	client.put(keyList, "a\nb\n")

	args := append([]string{cmdSync, flagFrom, urlIDs, flagOnce}, s3Common(fileS3)...)

	first := runS3Mem(t, store, mem, client, s3Files(), args...)
	require.NoError(t, first.err)
	assert.Contains(t, first.stderr, "outcome=changed")
	assert.Equal(t, []string{"a", "b"}, store.Members(liveKey))

	before := len(store.Calls())
	second := runS3Mem(t, store, mem, client, s3Files(), args...)

	require.NoError(t, second.err)
	assert.Contains(t, second.stderr, "outcome=unchanged")
	assert.Equal(t, []string{"PING ", "GET " + sourceKey, "HGETALL " + vipMeta}, store.Calls()[before:],
		"the second run writes nothing")

	client.put(keyList, "a\nz\n")

	third := runS3Mem(t, store, mem, client, s3Files(), args...)
	require.NoError(t, third.err)
	assert.Contains(t, third.stderr, "outcome=changed")
	assert.Equal(t, []string{"a", "z"}, store.Members(liveKey))

	client.mu.Lock()
	delete(client.objs, keyList)
	client.mu.Unlock()

	failed := runS3Mem(t, store, mem, client, s3Files(), args...)
	require.ErrorIs(t, failed.err, segmentadmin.ErrObjectMissing)
	assert.Equal(t, helper.ExitFailure, helper.ExitCodeOf(failed.err))
	assert.Contains(t, failed.stderr, "outcome=failed")
	assert.Equal(t, []string{"a", "z"}, store.Members(liveKey), "the previous set is kept")
}

func TestRun_syncLoopStopsWithTheContext(t *testing.T) {
	t.Parallel()

	store, client := admintest.New(), newFakeS3()
	client.put(keyList, "a\n")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	var out, errOut bytes.Buffer

	deps := segment.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(name string) ([]byte, error) { return []byte(s3Files()[name]), nil },
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			return backendOf(store, segmentstest.NewMemory()), nil
		},
		NewS3: func(context.Context, *connection.S3Spec, string) (segment.S3Client, error) { return client, nil },
	}

	args := append([]string{cmdSync, flagFrom, urlIDs, "--interval", "1h"}, s3Common(fileS3)...)

	// a cancelled context ends the loop before its first round; the store is not even reached
	err := segment.Run(ctx, args, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

// TestRun_noMemberIdInOutputFromS3 is the canary test of the commands that read objects.
func TestRun_noMemberIdInOutputFromS3(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		bad  bool
	}{
		{name: "import of an object", args: []string{cmdImport, flagFrom, urlIDs}},
		{name: "import of a prefix", args: []string{cmdImport, flagFrom, urlPrefix}},
		{name: "sync once", args: []string{cmdSync, flagFrom, urlPrefix, flagOnce}},
		{name: "sync once with a failing store", args: []string{cmdSync, flagFrom, urlPrefix, flagOnce}, bad: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, client := admintest.New(), newFakeS3()
			client.put(keyList, canary+"\n")
			client.put("ids/more.txt", "x,"+canary+"\n")

			if tt.bad {
				store.Fail("SADD", 1)
			}

			args := append(slices.Clone(tt.args), append(s3Common(fileS3), flagDebug)...)
			got := runS3(t, store, client, s3Files(), args...)

			assert.NotContains(t, strings.ToLower(got.all()), strings.ToLower(canary))

			for _, call := range append(store.Calls(), client.calls...) {
				assert.NotContains(t, strings.ToLower(call), strings.ToLower(canary))
			}
		})
	}
}

// TestRun_syncOnceWithTheLockHeld: an overlap is a warning that says why, and the exit code stays 0, so that a CronJob
// does not alarm on it. stat shows the lock and its ttl.
func TestRun_syncOnceWithTheLockHeld(t *testing.T) {
	t.Parallel()

	store, client := admintest.New(), newFakeS3()
	client.put(keyList, "a\nb\n")

	held, err := store.Lock(t.Context(), liveKey+":import:lock", "other", time.Hour)
	require.NoError(t, err)
	require.True(t, held)

	args := append([]string{cmdSync, flagFrom, urlIDs, flagOnce}, s3Common(fileS3)...)
	got := runS3(t, store, client, s3Files(), args...)

	require.NoError(t, got.err)
	assert.Contains(t, got.stderr, "outcome=skipped")
	assert.Contains(t, got.stderr, "level=WARN")
	assert.Contains(t, got.stderr, "holds the lock")
	assert.Empty(t, store.Members(liveKey))

	stat := runS3(t, store, client, s3Files(), append([]string{cmdStat}, s3Common(fileS3)...)...)

	require.NoError(t, stat.err)
	assert.Contains(t, stat.stdout, "import lock: held, ttl 1h0m0s")
}

func TestS3Objects_refuseAnObjectWithoutAnETag(t *testing.T) {
	t.Parallel()

	client := newFakeS3()
	client.put(keyList, "a\n")

	objects := segment.NewS3Objects(client, "bkt")

	_, err := objects.Get(t.Context(), keyList, "")
	require.ErrorIs(t, err, segmentadmin.ErrNoETag)
	assert.NotContains(t, client.calls, "GET "+keyList, "no read is made without If-Match")
}

func (*badTokenS3) HeadObject(
	context.Context, *s3.HeadObjectInput, ...func(*s3.Options),
) (*s3.HeadObjectOutput, error) {
	return &s3.HeadObjectOutput{}, nil
}

func (*badTokenS3) GetObject(
	context.Context, *s3.GetObjectInput, ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	return &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader(""))}, nil
}

func (b *badTokenS3) ListObjectsV2(
	_ context.Context, _ *s3.ListObjectsV2Input, _ ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	if b.calls >= len(b.pages) {
		return &s3.ListObjectsV2Output{}, nil
	}

	out := b.pages[b.calls]
	b.calls++

	return &out, nil
}

func TestS3Objects_List_BadContinuationToken(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cursor  string
		wantErr string
		pages   []s3.ListObjectsV2Output
	}{
		{
			name:    "truncated with empty next token",
			pages:   []s3.ListObjectsV2Output{{IsTruncated: aws.Bool(true)}},
			wantErr: "invalid continuation token",
		},
		{
			name:   "truncated with repeated token",
			cursor: "page-1",
			pages: []s3.ListObjectsV2Output{
				{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("page-1")},
			},
			wantErr: "invalid continuation token",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			objects := segment.NewS3Objects(&badTokenS3{pages: tt.pages}, "bkt")
			_, err := objects.List(t.Context(), "ids/", tt.cursor)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
