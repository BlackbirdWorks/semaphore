package urlredact_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const dialOp = "dial"

func joined(errs ...error) error { return errors.Join(errs...) }

type timeoutError struct{ timeout, temporary bool }

func (timeoutError) Error() string     { return "timed" }
func (e timeoutError) Timeout() bool   { return e.timeout }
func (e timeoutError) Temporary() bool { return e.temporary }

// An error without a URL goes back as it is, and an error with one that holds a [net.OpError] without a cause (whose
// text can not be read) is reduced without reading that text. Logging each of them writes a line.
func TestRedactURLError_ErrorWithoutACause(t *testing.T) {
	t.Parallel()

	password := testsecret.Decode("U0VDUkVUTUFSS0VSLWNhdXNlbGVzcw==")
	rawURL := "https://user:" + password + "@h.example/a?sig=" + password

	tests := []struct {
		err      error
		name     string
		wantSame bool
	}{
		{name: "a wrapper over it, no URL", err: fmt.Errorf(dialOp+": %w", &net.OpError{Op: dialOp}), wantSame: true},
		{name: "it alone", err: &net.OpError{Op: dialOp}, wantSame: true},
		{name: "a URL error over it", err: &url.Error{Op: get, URL: rawURL, Err: &net.OpError{Op: dialOp}}},
		{
			name: "a wrapper of a URL error over it",
			err:  fmt.Errorf("c: %w", &url.Error{Op: get, URL: rawURL, Err: &net.OpError{}}),
		},
		{
			name: "a join of a URL error and it",
			err:  joined(&url.Error{Op: get, URL: rawURL, Err: io.EOF}, &net.OpError{}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got error

			require.NotPanics(t, func() { got = urlredact.RedactURLError(tt.err) })
			require.NotPanics(t, func() { _ = urlredact.ErrorText(tt.err) })

			if tt.wantSame {
				assert.Same(t, tt.err, got)
			} else {
				assert.NotContains(t, urlredact.ErrorText(tt.err), password)
				assert.NotContains(t, fmt.Sprintf("%v %+v %#v", got, got, got), password)
			}

			for _, format := range []string{protocol.FormatJSON, "logfmt"} {
				var out bytes.Buffer

				logger, err := slogkit.New(format, fixtures.LogLevelInfo, slogkit.WithWriter(&out))
				require.NoError(t, err)

				require.NotPanics(t, func() { logger.Slog.Info("m", slogkit.Err(tt.err)) })
				assert.NotEmpty(t, out.String())
				assert.NotContains(t, out.String(), password)
			}
		})
	}
}

// The replacing node answers Timeout and Temporary exactly as the node it replaces, on the node itself: a wrapper that
// has neither method answers false, though a [url.Error] under it answers true.
func TestRedactURLError_TimeoutAndTemporaryAsTheOriginal(t *testing.T) {
	t.Parallel()

	password := testsecret.Decode("U0VDUkVUTUFSS0VSLWFuc3dlcg==")
	rawURL := "https://user:" + password + "@h.example/a"
	inner := &url.Error{Op: get, URL: rawURL, Err: os.ErrDeadlineExceeded}
	both := timeoutError{timeout: true, temporary: true}

	tests := []struct {
		err  error
		name string
	}{
		{
			name: "outer over a wrapper over a deadline",
			err:  &url.Error{Op: post, URL: plainURL, Err: fmt.Errorf("call: %w", inner)},
		},
		{name: "a url.Error over a deadline", err: inner},
		{name: "a wrapper over a deadline", err: fmt.Errorf("call: %w", inner)},
		{name: "a url.Error over both", err: &url.Error{Op: get, URL: rawURL, Err: both}},
		{name: "a url.Error over a quiet one", err: &url.Error{Op: get, URL: rawURL, Err: timeoutError{}}},
		{name: "a url.Error over EOF", err: &url.Error{Op: get, URL: rawURL, Err: io.EOF}},
		{name: "a join over a deadline", err: joined(inner, io.EOF)},
		{
			name: "a url.Error over a url.Error over both",
			err:  &url.Error{Op: get, URL: rawURL, Err: &url.Error{Op: get, URL: rawURL, Err: both}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := urlredact.RedactURLError(tt.err)

			assert.Equal(t, topAnswers(tt.err), topAnswers(got))
		})
	}
}

type netAnswers interface {
	error
	Timeout() bool
	Temporary() bool
}

// topAnswers are Timeout and Temporary of the top node itself, as a [net.Error] answers them.
func topAnswers(err error) [2]bool {
	var node any = err

	if asked, ok := node.(netAnswers); ok {
		return [2]bool{asked.Timeout(), asked.Temporary()}
	}

	return [2]bool{}
}

// A typed error above a URL error is not reachable after the reduction (it became a text node); the sentinel below is.
func TestRedactURLError_TypedErrorAboveAURLIsReplaced(t *testing.T) {
	t.Parallel()

	password := testsecret.Decode("U0VDUkVUTUFSS0VSLXR5cGVk")
	err := &wrapped{err: &url.Error{Op: get, URL: "https://u:" + password + "@h/a", Err: io.EOF}}

	got := urlredact.RedactURLError(err)

	_, found := errors.AsType[*wrapped](got)

	assert.False(t, found)
	require.ErrorIs(t, got, io.EOF)
}

type wrapped struct{ err error }

func (w *wrapped) Error() string { return "typed: " + w.err.Error() }
func (w *wrapped) Unwrap() error { return w.err }
