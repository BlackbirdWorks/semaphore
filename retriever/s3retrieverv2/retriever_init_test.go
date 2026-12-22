package s3retrieverv2_test

// Not parallel because the subtests use t.Setenv: the AWS SDK default config chain (third-party code) reads the AWS_*
// variables from the process environment. The clients built by Init talk to a local S3 endpoint.

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/s3retrieverv2"
)

const (
	usWestTwo = "us-west-2"
	usEastOne = "us-east-1"
	objectKey = "f/a.yaml"
	flagKey   = "flagA"
	flagsYAML = "flagA:\n  variations:\n    on: true\n    off: false\n  defaultRule:\n    variation: on\n"
)

// s3Endpoint is a local S3 endpoint with one bucket "b" that holds the object objectKey.
func s3Endpoint(tb testing.TB) *httptest.Server {
	tb.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		const etag = `"etag-a"`

		if req.URL.Query().Get("list-type") == "2" {
			writer.Header().Set("Content-Type", "application/xml")
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = fmt.Fprintf(writer, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>`+
				`<Name>b</Name><KeyCount>1</KeyCount><IsTruncated>false</IsTruncated>`+
				`<Contents><Key>`+objectKey+`</Key><ETag>%s</ETag></Contents></ListBucketResult>`, etag)

			return
		}

		if req.URL.Path != "/b/f/a.yaml" {
			writer.WriteHeader(http.StatusNotFound)

			return
		}

		writer.Header().Set("ETag", etag)
		writer.Header().Set("Content-Length", strconv.Itoa(len(flagsYAML)))

		if req.Header.Get("Range") != "" {
			writer.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(flagsYAML)-1, len(flagsYAML)))
			writer.WriteHeader(http.StatusPartialContent)
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = writer.Write([]byte(flagsYAML))
	}))
	tb.Cleanup(server.Close)

	return server
}

func TestRetriever_Init_defaultClients(t *testing.T) {
	tests := []struct {
		env        map[string]string
		name       string
		item       string
		prefix     string
		wantRegion string
		wantFlag   string
		wantErr    bool
		awsConfig  bool
		nilCtx     bool
	}{
		{name: "item mode with no AwsConfig", item: objectKey, wantRegion: usWestTwo, wantFlag: flagKey},
		{name: "prefix mode builds a lister", prefix: "f/", wantRegion: usWestTwo, wantFlag: flagKey},
		{name: "with AwsConfig", item: objectKey, awsConfig: true, wantRegion: usEastOne, wantFlag: flagKey},
		{name: "nil context", item: objectKey, nilCtx: true, wantRegion: usWestTwo, wantFlag: flagKey},
		{
			name: "default AWS config cannot be loaded", item: objectKey, wantErr: true,
			env: map[string]string{"AWS_PROFILE": "profile-that-does-not-exist"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AWS_REGION", usWestTwo)
			t.Setenv("AWS_ACCESS_KEY_ID", "test")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "test")

			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			endpoint := s3Endpoint(t)
			r := &s3retrieverv2.Retriever{
				Bucket: "b", Item: tt.item, Prefix: tt.prefix,
				// the options of the client point it at the local endpoint
				S3ClientOptions: []func(*s3.Options){func(o *s3.Options) {
					o.BaseEndpoint = aws.String(endpoint.URL)
					o.UsePathStyle = true
				}},
			}

			if tt.awsConfig {
				cfg, err := config.LoadDefaultConfig(t.Context(), config.WithRegion(usEastOne))
				require.NoError(t, err)

				r.AwsConfig = &cfg
			}

			ctx := t.Context()
			if tt.nilCtx {
				ctx = nil
			}

			initCtx := ctx
			if ctx != nil {
				initCtx = logctx.With(ctx, slog.New(slog.DiscardHandler))
			}

			err := r.Init(initCtx, nil)
			if tt.wantErr {
				require.Error(t, err)
				assert.Equal(t, retriever.RetrieverError, r.Status())

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantRegion, r.AwsConfig.Region)
			assert.Equal(t, retriever.RetrieverReady, r.Status())

			got, err := r.Retrieve(t.Context())
			require.NoError(t, err)
			assert.Contains(t, string(got), tt.wantFlag)
		})
	}
}
