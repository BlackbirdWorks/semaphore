package awsbody_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
)

// stackOf applies the API options of cfg to a new stack, as a client does for each operation.
func stackOf(t *testing.T, cfg *aws.Config) *middleware.Stack {
	t.Helper()

	stack := middleware.NewStack("test", smithyhttp.NewStackRequest)

	for _, option := range cfg.APIOptions {
		require.NoError(t, option(stack))
	}

	return stack
}

// stepIDs counts the steps with the id of the middleware in the build step of the stack.
func stepIDs(stack *middleware.Stack) int {
	count := 0

	for _, id := range stack.Build.List() {
		if id == awsbody.StepID {
			count++
		}
	}

	return count
}

// handleFunc adapts a function to the next handler of a build step.
type handleFunc func(ctx context.Context, in middleware.BuildInput) (middleware.BuildOutput, middleware.Metadata, error)

func (f handleFunc) HandleBuild(
	ctx context.Context, in middleware.BuildInput,
) (middleware.BuildOutput, middleware.Metadata, error) {
	return f(ctx, in)
}

// runStep runs the build step of the stack on a request and returns the request that the next handler got.
func runStep(t *testing.T, stack *middleware.Stack, request any) (any, error) {
	t.Helper()

	step, found := stack.Build.Get(awsbody.StepID)
	require.True(t, found, "the stack has the step")

	var got any

	_, _, err := step.HandleBuild(
		t.Context(),
		middleware.BuildInput{Request: request},
		handleFunc(
			func(_ context.Context, input middleware.BuildInput) (middleware.BuildOutput, middleware.Metadata, error) {
				got = input.Request

				return middleware.BuildOutput{}, middleware.Metadata{}, nil
			},
		),
	)
	if err != nil {
		return got, fmt.Errorf("run the step: %w", err)
	}

	return got, nil
}

// writerToReader is a stream with WriteTo and no Seek.
type writerToReader struct{ io.Reader }

func (w writerToReader) WriteTo(dst io.Writer) (int64, error) {
	written, err := io.Copy(dst, w.Reader)
	if err != nil {
		return written, fmt.Errorf("copy: %w", err)
	}

	return written, nil
}

// brokenSeeker is a stream with WriteTo that seeks until broken is set, and then fails.
type brokenSeeker struct {
	io.ReadSeeker

	broken bool
}

func (b *brokenSeeker) WriteTo(dst io.Writer) (int64, error) {
	written, err := io.Copy(dst, b.ReadSeeker)
	if err != nil {
		return written, fmt.Errorf("copy: %w", err)
	}

	return written, nil
}

func (b *brokenSeeker) Seek(offset int64, whence int) (int64, error) {
	if b.broken {
		return 0, errSeek
	}

	position, err := b.ReadSeeker.Seek(offset, whence)
	if err != nil {
		return position, fmt.Errorf("seek: %w", err)
	}

	return position, nil
}

var errSeek = errors.New("seek failed")

func requestWith(t *testing.T, stream io.Reader) *smithyhttp.Request {
	t.Helper()

	request, ok := smithyhttp.NewStackRequest().(*smithyhttp.Request)
	require.True(t, ok)

	if stream == nil {
		return request
	}

	request, err := request.SetStream(stream)
	require.NoError(t, err)

	return request
}

func TestConfig_AppliedTwiceRegistersTheStepOnce(t *testing.T) {
	t.Parallel()

	base := aws.Config{}
	once := awsbody.Config(&base)
	twice := awsbody.Config(&once)

	assert.Empty(t, base.APIOptions, "the argument is not modified")
	assert.Equal(t, 1, stepIDs(stackOf(t, &once)))
	assert.Equal(t, 1, stepIDs(stackOf(t, &twice)))
}

func TestConfig_ClientOfAConfigAppliedTwiceWorks(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	cfg := aws.Config{
		Region:       region,
		Credentials:  credentials.NewStaticCredentialsProvider("id", "secret", ""),
		HTTPClient:   server.Client(),
		BaseEndpoint: aws.String(server.URL),
		Retryer:      func() aws.Retryer { return aws.NopRetryer{} },
	}
	once := awsbody.Config(&cfg)
	twice := awsbody.Config(&once)

	client := s3.NewFromConfig(twice, func(opts *s3.Options) { opts.UsePathStyle = true })

	_, err := client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String("b"), Key: aws.String("k"), Body: strings.NewReader("data"),
	})
	require.NoError(t, err)
}

// handBuilt is a build step with the id of the step of the package.
type handBuilt struct{}

func (handBuilt) ID() string { return awsbody.StepID }

func (handBuilt) HandleBuild(
	_ context.Context, in middleware.BuildInput, _ middleware.BuildHandler,
) (middleware.BuildOutput, middleware.Metadata, error) {
	return middleware.BuildOutput{Result: in.Request}, middleware.Metadata{}, nil
}

func TestConfig_KeepsAStepWithTheSameIDAddedByHand(t *testing.T) {
	t.Parallel()

	stack := middleware.NewStack("test", smithyhttp.NewStackRequest)
	require.NoError(t, stack.Build.Add(handBuilt{}, middleware.After))

	cfg := awsbody.Config(&aws.Config{})
	for _, option := range cfg.APIOptions {
		require.NoError(t, option(stack), "a step with the id is there already: nothing is added, nothing fails")
	}

	assert.Equal(t, 1, stepIDs(stack))

	step, found := stack.Build.Get(awsbody.StepID)
	require.True(t, found)
	assert.IsType(t, handBuilt{}, step, "the step of the caller stays")
}

func TestConfig_StepOnTheStream(t *testing.T) {
	t.Parallel()

	plain := io.Reader(strings.NewReader("plain"))
	tests := []struct {
		request func(t *testing.T) any
		check   func(t *testing.T, in any, got any)
		name    string
		wantErr string
	}{
		{
			name: "a request without a stream is passed as it is",
			request: func(t *testing.T) any {
				t.Helper()

				return requestWith(t, nil)
			},
			check: func(t *testing.T, input, got any) {
				t.Helper()
				assert.Same(t, input, got)
			},
		},
		{
			name: "a stream without WriteTo is passed as it is",
			request: func(t *testing.T) any {
				t.Helper()

				return requestWith(t, struct{ io.Reader }{plain})
			},
			check: func(t *testing.T, input, got any) {
				t.Helper()
				assert.Same(t, input, got)
			},
		},
		{
			name:    "a request that is not an HTTP request is passed as it is",
			request: func(*testing.T) any { return "not a request" },
			check: func(t *testing.T, input, got any) {
				t.Helper()
				assert.Equal(t, input, got)
			},
		},
		{
			name: "a stream with WriteTo and without Seek is replaced by one that reads only",
			request: func(t *testing.T) any {
				t.Helper()

				return requestWith(t, writerToReader{strings.NewReader("data")})
			},
			check: func(t *testing.T, _, got any) {
				t.Helper()

				stream := requireRequest(t, got).GetStream()
				assert.NotImplements(t, (*io.WriterTo)(nil), stream)
				assert.NotImplements(t, (*io.Seeker)(nil), stream)

				data, err := io.ReadAll(stream)
				require.NoError(t, err)
				assert.Equal(t, "data", string(data))
			},
		},
		{
			name: "a stream with WriteTo and Seek keeps Seek",
			request: func(t *testing.T) any {
				t.Helper()

				return requestWith(t, strings.NewReader("data"))
			},
			check: func(t *testing.T, _, got any) {
				t.Helper()

				stream := requireRequest(t, got).GetStream()
				assert.NotImplements(t, (*io.WriterTo)(nil), stream)
				assert.Implements(t, (*io.Seeker)(nil), stream)
			},
		},
		{
			name: "a stream that cannot seek again is an error",
			request: func(t *testing.T) any {
				t.Helper()

				stream := &brokenSeeker{ReadSeeker: strings.NewReader("data")}
				request := requestWith(t, stream)
				stream.broken = true

				return request
			},
			wantErr: "replace the request body",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := awsbody.Config(&aws.Config{})
			stack := stackOf(t, &cfg)
			input := tt.request(t)

			got, err := runStep(t, stack, input)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.ErrorIs(t, err, errSeek)
				assert.ErrorContains(t, err, "build the request", "the error of the step itself is described")

				return
			}

			require.NoError(t, err)
			tt.check(t, input, got)
		})
	}
}

func requireRequest(t *testing.T, value any) *smithyhttp.Request {
	t.Helper()

	request, ok := value.(*smithyhttp.Request)
	require.True(t, ok)

	return request
}

func TestConfig_ErrorsOfTheRestOfTheStackAreNotChanged(t *testing.T) {
	t.Parallel()

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
	}))
	t.Cleanup(failing.Close)

	gone := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	goneURL := gone.URL
	gone.Close()

	tests := []struct {
		as   func(error) bool
		name string
		url  string
	}{
		{name: "an error answer", url: failing.URL, as: func(err error) bool {
			var (
				apiErr  smithy.APIError
				respErr *awshttp.ResponseError
			)

			return errors.As(err, &apiErr) && errors.As(err, &respErr) && apiErr.ErrorCode() == "AccessDenied"
		}},
		{name: "a send error", url: goneURL, as: func(err error) bool {
			var opErr *smithy.OperationError

			return errors.As(err, &opErr)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			put := func(cfg aws.Config) error {
				cfg.Region = region
				cfg.Credentials = credentials.NewStaticCredentialsProvider("id", "secret", "")
				cfg.BaseEndpoint = aws.String(tt.url)
				cfg.Retryer = func() aws.Retryer { return aws.NopRetryer{} }

				client := s3.NewFromConfig(cfg, func(opts *s3.Options) { opts.UsePathStyle = true })

				_, err := client.PutObject(t.Context(), &s3.PutObjectInput{
					Bucket: aws.String("b"), Key: aws.String("k"), Body: strings.NewReader("data"),
				})
				if err != nil {
					return fmt.Errorf("put object: %w", err)
				}

				return nil
			}

			plain := put(aws.Config{})
			hardened := put(awsbody.Config(&aws.Config{}))

			require.Error(t, plain)
			require.Error(t, hardened)
			assert.True(t, tt.as(plain))
			assert.True(t, tt.as(hardened))
			assert.Equal(t, plain.Error(), hardened.Error())
		})
	}
}
