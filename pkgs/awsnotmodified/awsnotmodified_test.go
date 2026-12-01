package awsnotmodified_test

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/awsnotmodified"
)

func TestIs(t *testing.T) {
	t.Parallel()

	notModified := &smithy.GenericAPIError{Code: "NotModified"}

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "nil", err: nil},
		{name: "another error", err: io.EOF},
		{name: "the NotModified code", err: notModified, want: true},
		{name: "the code, wrapped", err: fmt.Errorf("wrapped: %w", notModified), want: true},
		{name: "another code", err: &smithy.GenericAPIError{Code: "NoSuchKey"}},
		{name: "a transport error", err: &url.Error{Op: "Get", URL: "x", Err: io.EOF}},
		{
			name: "a 304 in the response error",
			err: &awshttp.ResponseError{
				ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{
					Response: &http.Response{StatusCode: http.StatusNotModified},
				}, Err: io.EOF},
			},
			want: true,
		},
		{
			name: "a 404 in the response error",
			err: &awshttp.ResponseError{
				ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{
					Response: &http.Response{StatusCode: http.StatusNotFound},
				}, Err: io.EOF},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, awsnotmodified.Is(tt.err))
		})
	}
}
