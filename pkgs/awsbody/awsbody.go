package awsbody

import (
	"context"
	"fmt"
	"io"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/smithy-go/middleware"
	"github.com/aws/smithy-go/transport/http"
)

// StepID is the identifier of the build step in the stack of an operation, for a test that looks for it in the
// options of a client.
const StepID = "SemaphoreRequestBodyWithoutWriterTo"

// Config returns a copy of cfg whose clients hide WriteTo from the stream of each request (see the package comment).
// Applying it to a configuration that has it already changes nothing. The options of cfg are copied: the argument is
// not modified.
func Config(cfg *aws.Config) aws.Config {
	out := cfg.Copy()
	out.APIOptions = append(slices.Clone(cfg.APIOptions), apiOption)

	return out
}

// apiOption adds the build step, once for each stack.
func apiOption(stack *middleware.Stack) error {
	if _, found := stack.Build.Get(StepID); found {
		return nil
	}

	err := stack.Build.Add(readerOnly{}, middleware.After)
	if err != nil {
		return fmt.Errorf("add the request body step: %w", err)
	}

	return nil
}

// readerOnly is the build step that replaces the stream of the request by one without WriteTo.
type readerOnly struct{}

func (readerOnly) ID() string { return StepID }

func (readerOnly) HandleBuild(
	ctx context.Context, input middleware.BuildInput, next middleware.BuildHandler,
) (middleware.BuildOutput, middleware.Metadata, error) {
	replaced, err := hideWriteTo(input.Request)
	if err != nil {
		return middleware.BuildOutput{}, middleware.Metadata{}, fmt.Errorf("build the request: %w", err)
	}

	input.Request = replaced

	// the rest of the stack (finalize, send, deserialize) runs inside next: its errors are not ours to wrap
	out, metadata, err := next.HandleBuild(ctx, input)

	return out, metadata, unchanged(err)
}

// unchanged returns an error of the SDK to the SDK as it is: the retryer and the callers classify it by its type.
func unchanged(err error) error { return err }

// hideWriteTo returns the request with a stream that has no WriteTo, or the request itself when its stream has none.
func hideWriteTo(request any) (any, error) {
	req, ok := request.(*http.Request)
	if !ok {
		return request, nil
	}

	stream := req.GetStream()
	if stream == nil {
		return request, nil
	}

	if _, hasWriteTo := stream.(io.WriterTo); !hasWriteTo {
		return request, nil
	}

	replaced, err := req.SetStream(withoutWriteTo(stream))
	if err != nil {
		return nil, fmt.Errorf("replace the request body: %w", err)
	}

	return replaced, nil
}

// withoutWriteTo wraps the stream in a type that has Read, and Seek when the stream has it, and nothing else.
func withoutWriteTo(stream io.Reader) io.Reader {
	if seeker, ok := stream.(io.ReadSeeker); ok {
		return struct{ io.ReadSeeker }{seeker}
	}

	return struct{ io.Reader }{stream}
}
