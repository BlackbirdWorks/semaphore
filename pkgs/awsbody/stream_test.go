package awsbody_test

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
)

const largeSize = 24<<20 + 12345 // not a multiple of any buffer or chunk size

// decodeChunked reads the body of a request with Content-Encoding aws-chunked ("<hex size>\r\n<data>\r\n" chunks, a
// chunk of size 0, then the trailers) and returns the data of the chunks.
func decodeChunked(body io.Reader) ([]byte, error) {
	reader := bufio.NewReader(body)

	var data []byte

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("read the chunk size: %w", err)
		}

		size, _, _ := strings.Cut(strings.TrimSpace(line), ";")

		length, err := strconv.ParseInt(size, 16, 64)
		if err != nil {
			return nil, fmt.Errorf("parse the chunk size: %w", err)
		}

		if length == 0 {
			return data, nil
		}

		chunk := make([]byte, length)

		_, err = io.ReadFull(reader, chunk)
		if err != nil {
			return nil, fmt.Errorf("read a chunk: %w", err)
		}

		data = append(data, chunk...)

		_, err = reader.Discard(2) // the CRLF after the chunk
		if err != nil {
			return nil, fmt.Errorf("read the end of a chunk: %w", err)
		}
	}
}

// TestConfig_StreamsLargeBodiesUnchanged proves that a large body reaches the server byte for byte through a client
// of the configuration, with a stream that can seek (sent as it is) and with one that cannot (sent in the chunked
// encoding of the SDK).
func TestConfig_StreamsLargeBodiesUnchanged(t *testing.T) {
	t.Parallel()

	data := make([]byte, largeSize)
	_, err := rand.Read(data)
	require.NoError(t, err)

	want := sha256.Sum256(data)

	tests := []struct {
		body   func() io.Reader
		name   string
		secure bool
	}{
		{name: "a stream that seeks", body: func() io.Reader { return bytes.NewReader(data) }},
		{name: "a stream that does not seek", secure: true, body: func() io.Reader {
			return struct{ io.Reader }{bytes.NewReader(data)}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			received := make(chan [32]byte, 1)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var (
					got       []byte
					readError error
				)

				if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
					got, readError = decodeChunked(r.Body)
				} else {
					got, readError = io.ReadAll(r.Body)
				}

				if readError != nil {
					got = []byte(readError.Error())
				}

				received <- sha256.Sum256(got)

				w.WriteHeader(http.StatusOK)
			}))

			if tt.secure {
				server.StartTLS()
			} else {
				server.Start()
			}

			t.Cleanup(server.Close)

			cfg := aws.Config{
				Region:       "us-east-1",
				Credentials:  credentials.NewStaticCredentialsProvider("id", "secret", ""),
				HTTPClient:   server.Client(),
				BaseEndpoint: aws.String(server.URL),
				Retryer:      func() aws.Retryer { return aws.NopRetryer{} },
			}

			client := s3.NewFromConfig(awsbody.Config(&cfg), func(opts *s3.Options) { opts.UsePathStyle = true })

			_, putErr := client.PutObject(t.Context(), &s3.PutObjectInput{
				Bucket:        aws.String("b"),
				Key:           aws.String("k"),
				Body:          tt.body(),
				ContentLength: aws.Int64(int64(len(data))),
			})
			require.NoError(t, putErr)
			assert.Equal(t, want, <-received, "the server received the bytes that were sent")
		})
	}
}
