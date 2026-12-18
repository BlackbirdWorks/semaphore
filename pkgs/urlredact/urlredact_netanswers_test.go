package urlredact_test

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// netLikeError is an inner error that answers Timeout and Temporary, as a [net.OpError] does.
type netLikeError struct{}

func (netLikeError) Error() string   { return "net like" }
func (netLikeError) Timeout() bool   { return true }
func (netLikeError) Temporary() bool { return true }

// asked is what a caller learns from an error: the direct checks on the top node, and the node that [errors.As] finds.
type asked struct {
	directTimeoutFound, directTimeout     bool
	directTemporaryFound, directTemporary bool
	asFound, asTimeout, asTemporary       bool
}

func askAll(err error) asked {
	var got asked

	var node any = err

	if direct, ok := node.(interface{ Timeout() bool }); ok {
		got.directTimeoutFound, got.directTimeout = true, direct.Timeout()
	}

	if direct, ok := node.(interface{ Temporary() bool }); ok {
		got.directTemporaryFound, got.directTemporary = true, direct.Temporary()
	}

	if netErr, ok := errors.AsType[netAnswers](err); ok {
		got.asFound, got.asTimeout, got.asTemporary = true, netErr.Timeout(), netErr.Temporary()
	}

	return got
}

// The answers of a caller to Timeout and Temporary, on the top node and by [errors.As], are the same on the input and
// on the result: a replacing node has the methods exactly when the node it replaces has them.
func TestRedactURLError_AnswersEqualInputAndResult(t *testing.T) {
	t.Parallel()

	marker := testsecret.Decode("U0VDUkVUTUFSS0VSLWRpZmY=")
	rawURL := "https://u:" + marker + "@h.example/a?x=1"
	deadline := &url.Error{Op: get, URL: rawURL, Err: os.ErrDeadlineExceeded}
	quiet := &url.Error{Op: get, URL: rawURL, Err: io.EOF}

	tests := []struct {
		err        error
		name       string
		wantTimeAs bool
	}{
		{name: "a bare url.Error over a deadline", err: deadline, wantTimeAs: true},
		{name: "a wrapper over it", err: fmt.Errorf("call: %w", deadline), wantTimeAs: true},
		{name: "two wrappers over it", err: fmt.Errorf("a: %w", fmt.Errorf("b: %w", deadline)), wantTimeAs: true},
		{
			name:       "a url.Error over a net like error",
			err:        &url.Error{Op: get, URL: rawURL, Err: netLikeError{}},
			wantTimeAs: true,
		},
		{
			name:       "an outer url.Error over a wrapper over an inner url.Error",
			err:        &url.Error{Op: post, URL: plainURL, Err: fmt.Errorf("call: %w", deadline)},
			wantTimeAs: false, // the outer url.Error asks its direct cause, the wrapper, which has no answer
		},
		{name: "a join of a deadline and a plain error", err: joined(deadline, io.EOF), wantTimeAs: true},
		{name: "a wrapper over a url.Error with no timeout", err: fmt.Errorf("call: %w", quiet)},
		{
			name:       "a URL only in the text, over a timeout cause",
			err:        fmt.Errorf("fetch %s: %w", rawURL, netLikeError{}),
			wantTimeAs: true,
		},
		{name: "no URL at all", err: fmt.Errorf("call: %w", os.ErrDeadlineExceeded), wantTimeAs: true},
		{name: "a nil error", err: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := urlredact.RedactURLError(tt.err)

			assert.Equal(t, askAll(tt.err), askAll(got))
			assert.Equal(t, tt.wantTimeAs, askAll(got).asTimeout)

			if got != nil {
				assert.NotContains(t, got.Error(), marker)
				assert.NotContains(t, got.Error(), "u:"+marker)
			}
		})
	}
}
