package kinesisexporter

import (
	"context"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// withoutWriterTo is a client option that hides the WriterTo method of the body of each request.
//
// The body of a request of smithy-go has a WriteTo method that fails with [io.EOF] once the SDK has closed the body,
// and the SDK closes it as soon as the response arrives. net/http reads the body one more time after it has sent
// it (to see that it has no more bytes); when the server answers first, that read hits the closed body, net/http
// takes it for a failed write and closes the connection while the SDK reads the 200 answer: the call fails with
// "use of closed network connection". A body that only has Read answers [io.EOF] after it was closed, which net/http
// accepts.
func withoutWriterTo(options *kinesis.Options) {
	options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
		return stack.Build.Add(readerOnlyBody{}, middleware.After)
	})
}

// readerOnlyBody is the build step that replaces the stream of the request by one with Read and Seek only.
type readerOnlyBody struct{}

func (readerOnlyBody) ID() string { return "KinesisExporterBodyReaderOnly" }

func (readerOnlyBody) HandleBuild(
	ctx context.Context, input middleware.BuildInput, next middleware.BuildHandler,
) (middleware.BuildOutput, middleware.Metadata, error) {
	req, ok := input.Request.(*smithyhttp.Request)
	if ok {
		if seeker, seekable := req.GetStream().(io.ReadSeeker); seekable {
			replaced, err := req.SetStream(struct{ io.ReadSeeker }{seeker})
			if err != nil {
				return middleware.BuildOutput{}, middleware.Metadata{}, fmt.Errorf("kinesis request body: %w", err)
			}

			input.Request = replaced
		}
	}

	out, metadata, err := next.HandleBuild(ctx, input)
	if err != nil {
		return out, metadata, fmt.Errorf("kinesis request: %w", err)
	}

	return out, metadata, nil
}
