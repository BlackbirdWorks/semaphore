package s3retrieverv2_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever/s3retrieverv2"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

type negOffsetDownloader struct{}

type badTokenLister struct {
	pages []s3.ListObjectsV2Output
	calls int
}

func (negOffsetDownloader) DownloadObject(
	_ context.Context,
	input *transfermanager.DownloadObjectInput,
	_ ...func(*transfermanager.Options),
) (*transfermanager.DownloadObjectOutput, error) {
	_, err := input.WriterAt.WriteAt([]byte("x"), -1)
	if err != nil {
		return nil, fmt.Errorf("write at negative offset: %w", err)
	}

	return &transfermanager.DownloadObjectOutput{}, nil
}

func (l *badTokenLister) ListObjectsV2(
	_ context.Context, _ *s3.ListObjectsV2Input, _ ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	if l.calls >= len(l.pages) {
		return &s3.ListObjectsV2Output{}, nil
	}

	out := l.pages[l.calls]
	l.calls++

	return &out, nil
}

func TestRetriever_AuditFixes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		run       func(t *testing.T) error
		name      string
		wantInMsg string
	}{
		{
			name: "negative WriteAt offset is rejected",
			run: func(t *testing.T) error {
				t.Helper()

				ret := cfg{Item: flagsYAMLKey}.build()
				ret.SetDownloader(negOffsetDownloader{})
				require.NoError(t, ret.Init(t.Context(), nil))

				_, err := ret.Retrieve(t.Context())
				if err != nil {
					return fmt.Errorf("retrieve: %w", err)
				}

				return nil
			},
			wantInMsg: "negative write offset",
		},
		{
			name: "truncated listing with empty continuation token is rejected",
			run: func(t *testing.T) error {
				t.Helper()

				ret := cfg{Prefix: "flags/"}.build()
				ret.SetDownloader(negOffsetDownloader{})
				ret.SetLister(&badTokenLister{pages: []s3.ListObjectsV2Output{{IsTruncated: aws.Bool(true)}}})
				require.NoError(t, ret.Init(t.Context(), nil))

				_, err := ret.Retrieve(t.Context())
				if err != nil {
					return fmt.Errorf("retrieve: %w", err)
				}

				return nil
			},
			wantInMsg: "empty or repeated continuation token",
		},
		{
			name: "truncated listing with repeated continuation token is rejected",
			run: func(t *testing.T) error {
				t.Helper()

				ret := cfg{Prefix: "flags/"}.build()
				ret.SetDownloader(negOffsetDownloader{})
				ret.SetLister(&badTokenLister{pages: []s3.ListObjectsV2Output{
					{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("tok")},
					{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("tok")},
				}})
				require.NoError(t, ret.Init(t.Context(), nil))

				_, err := ret.Retrieve(t.Context())
				if err != nil {
					return fmt.Errorf("retrieve: %w", err)
				}

				return nil
			},
			wantInMsg: "empty or repeated continuation token",
		},
		{
			name: "oversized Content-Length rejects immediately",
			run: func(t *testing.T) error {
				t.Helper()

				var sentBody atomic.Bool

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Length", "999999999")
					w.Header().Set("ETag", `"big"`)
					w.WriteHeader(http.StatusOK)
					sentBody.Store(true)
				}))
				t.Cleanup(srv.Close)

				ret := &s3retrieverv2.Retriever{
					Bucket: "b",
					Item:   flagsYAMLKey,
					AwsConfig: &aws.Config{
						Region:       "us-east-1",
						BaseEndpoint: aws.String(srv.URL),
						Credentials:  credentials.NewStaticCredentialsProvider("a", "b", ""),
					},
					S3ClientOptions: []func(*s3.Options){func(o *s3.Options) { o.UsePathStyle = true }},
				}
				require.NoError(t, ret.Init(t.Context(), nil))

				_, err := ret.Retrieve(t.Context())
				require.ErrorIs(t, err, boundedio.ErrTooLarge)
				assert.True(t, sentBody.Load())
				assert.Greater(t, int64(999999999), shared.MaxBodyBytes)

				return fmt.Errorf("retrieve: %w", err)
			},
			wantErr: boundedio.ErrTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.run(t)
			require.Error(t, err)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}

			if tt.wantInMsg != "" {
				assert.Contains(t, err.Error(), tt.wantInMsg)
			}
		})
	}
}

func TestRetriever_GetObjectDownloader(t *testing.T) {
	t.Parallel()

	const validYAML = "f:\n  variations: {on: true}\n"

	tests := []struct {
		handler   func(w http.ResponseWriter, r *http.Request)
		wantErr   error
		name      string
		wantBody  string
		wantInMsg string
	}{
		{
			name: "known Content-Length valid body",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Length", strconv.Itoa(len(validYAML)))
				w.Header().Set("ETag", `"ok"`)
				w.WriteHeader(http.StatusOK)
				//nolint:errcheck // best-effort write in test handler
				_, _ = io.WriteString(w, validYAML)
			},
			wantBody: validYAML,
		},
		{
			name: "chunked transfer within limit",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("ETag", `"chunked"`)
				w.WriteHeader(http.StatusOK)

				flusher, ok := w.(http.Flusher)
				//nolint:errcheck // best-effort write in test handler
				_, _ = io.WriteString(w, validYAML)

				if ok {
					flusher.Flush()
				}
			},
			wantBody: validYAML,
		},
		{
			name: "chunked transfer over limit",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("ETag", `"big-chunk"`)
				w.WriteHeader(http.StatusOK)

				flusher, ok := w.(http.Flusher)
				buf := make([]byte, 64*1024)
				rem := int(shared.MaxBodyBytes) + 1

				for rem > 0 {
					chunk := min(rem, len(buf))

					_, err := w.Write(buf[:chunk])
					if err != nil {
						return
					}

					rem -= chunk
				}

				if ok {
					flusher.Flush()
				}
			},
			wantErr: boundedio.ErrTooLarge,
		},
		{
			name: "truncated body shorter than Content-Length",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Length", "100")
				w.Header().Set("ETag", `"short"`)
				w.WriteHeader(http.StatusOK)
				//nolint:errcheck // best-effort write in test handler
				_, _ = io.WriteString(w, "short")
			},
			wantInMsg: "unexpected EOF",
		},
		{
			name: "server returns 404 NoSuchKey",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				//nolint:errcheck // best-effort write in test handler
				_, _ = io.WriteString(w, `<?xml version="1.0"?><Error><Code>NoSuchKey</Code></Error>`)
			},
			wantInMsg: "get S3 object",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(tt.handler))
			t.Cleanup(srv.Close)

			ret := &s3retrieverv2.Retriever{
				Bucket: "b",
				Item:   flagsYAMLKey,
				AwsConfig: &aws.Config{
					Region:       "us-east-1",
					BaseEndpoint: aws.String(srv.URL),
					Credentials:  credentials.NewStaticCredentialsProvider("a", "b", ""),
				},
				S3ClientOptions: []func(*s3.Options){func(o *s3.Options) { o.UsePathStyle = true }},
			}
			require.NoError(t, ret.Init(t.Context(), nil))

			got, err := ret.Retrieve(t.Context())
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			if tt.wantInMsg != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantInMsg)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, string(got))
		})
	}
}
