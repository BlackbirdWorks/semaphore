package urlredact_test

import (
	"context"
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
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// walk calls visit for every error of the tree of err: the chain, and every branch of a join or a multi-wrap.
func walk(err error, visit func(error)) {
	if err == nil {
		return
	}

	visit(err)

	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, branch := range multi.Unwrap() {
			walk(branch, visit)
		}

		return
	}

	walk(errors.Unwrap(err), visit)
}

// urlErrorOf is err as a [*url.Error], when it is one itself.
func urlErrorOf(err any) (*url.Error, bool) {
	urlErr, ok := err.(*url.Error)

	return urlErr, ok
}

// requireSafeTree asserts that no error of the tree shows a secret, with any verb or in the URL field of a [url.Error].
func requireSafeTree(t *testing.T, got error, secrets ...string) {
	t.Helper()

	for _, secret := range secrets {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
			require.NotContains(t, fmt.Sprintf(verb, got), secret, verb)
		}

		walk(got, func(node error) {
			assert.NotContains(t, node.Error(), secret, "%T", node)
			assert.NotContains(t, fmt.Sprintf("%#v", node), secret, "%T", node)

			if urlErr, ok := urlErrorOf(node); ok {
				assert.NotContains(t, urlErr.URL, secret)
			}
		})
	}
}

type treeRow struct {
	err     error
	name    string
	wantIs  []error
	wantNot []error
}

// treeRows are the shapes of a tree around a URL with a password, a secret query value and a parse error.
func treeRows(parseErr error, rawURL string) []treeRow {
	withSecret := &url.Error{Op: get, URL: rawURL, Err: io.EOF}
	inner := &url.Error{Op: get, URL: rawURL, Err: parseErr}
	dial := &net.OpError{Op: "dial", Net: "tcp"}

	return []treeRow{
		{name: "wrap by %w", err: fmt.Errorf("proxy: %w", parseErr)},
		{name: "join of a parse error and a sentinel", err: errors.Join(parseErr, io.EOF), wantIs: []error{io.EOF}},
		{
			name: "url.Error in url.Error", wantIs: []error{io.EOF}, wantNot: []error{withSecret},
			err: &url.Error{Op: post, URL: plainURL, Err: withSecret},
		},
		{
			name: "parse error in a url.Error",
			err:  &url.Error{Op: post, URL: plainURL, Err: fmt.Errorf("proxy: %w", parseErr)},
		},
		{name: "parse error at depth 1", err: fmt.Errorf("call: %w", parseErr)},
		{name: "parse error at depth 2", err: fmt.Errorf("call: %w", fmt.Errorf("step: %w", parseErr))},
		{name: "parse error at depth 3", err: fmt.Errorf("a: %w", fmt.Errorf("b: %w", fmt.Errorf("c: %w", parseErr)))},
		{
			name: "outer, a url.Error that is no parse error, a parse error",
			err:  &url.Error{Op: post, URL: plainURL, Err: inner},
		},
		{
			name:   "net.OpError holding a url.Error with a secret",
			wantIs: []error{io.EOF}, wantNot: []error{withSecret},
			err: &net.OpError{Op: dial.Op, Net: dial.Net, Err: withSecret},
		},
		{
			name: "net.OpError holding a parse error in a join", wantIs: []error{io.EOF},
			err: errors.Join(&net.OpError{Op: dial.Op, Err: parseErr}, io.EOF),
		},
		{
			name: "multi %w", wantIs: []error{io.EOF, context.DeadlineExceeded},
			err: fmt.Errorf("%w; %w", withSecret, context.DeadlineExceeded),
		},
		{
			name: "text with user info over a sentinel", wantIs: []error{os.ErrDeadlineExceeded},
			err: fmt.Errorf("get %s: %w", rawURL, os.ErrDeadlineExceeded),
		},
	}
}

// Whatever the shape of the tree, no error that is reachable shows a secret (user info, a secret query value, the raw
// text of a URL that does not parse); the safe sentinels stay reachable and the replaced nodes do not.
func TestRedactURLError_TheWholeTreeIsSafe(t *testing.T) {
	t.Parallel()

	password := testsecret.Decode("U0VDUkVUTUFSS0VSLXRyZWU=")
	query := testsecret.Decode("U0VDUkVUTUFSS0VSLXF1ZXJ5")
	rawURL := "https://user:" + password + "@h.example/a?sig=" + query

	_, parseErr := url.Parse("https://user:" + password)
	require.Error(t, parseErr)

	for _, tt := range treeRows(parseErr, rawURL) {
		for _, hostOnly := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s hostOnly=%v", tt.name, hostOnly), func(t *testing.T) {
				t.Parallel()

				redact := urlredact.RedactURLError
				if hostOnly {
					redact = urlredact.RedactSecretPathError
				}

				got := redact(tt.err)

				require.Error(t, got)
				requireSafeTree(t, got, password, query)

				for _, want := range tt.wantIs {
					require.ErrorIs(t, got, want)
				}

				for _, not := range tt.wantNot {
					require.NotErrorIs(t, got, not)
				}
			})
		}
	}
}

// A typed error that does not carry the URL stays in the chain, and the replaced node answers Timeout and Temporary as
// the node it replaces: the check of those methods is made on the immediate cause, and does not follow Unwrap.
func TestRedactURLError_KeepsTimeoutAndTemporary(t *testing.T) {
	t.Parallel()

	password := testsecret.Decode("U0VDUkVUTUFSS0VSLXRpbWVvdXQ=")
	rawURL := "https://user:" + password + "@h.example/a"

	tests := []struct {
		err         error
		name        string
		wantTimeout bool
	}{
		{
			name:        "a url.Error over a deadline",
			err:         &url.Error{Op: get, URL: rawURL, Err: os.ErrDeadlineExceeded},
			wantTimeout: true,
		},
		{
			name: "an outer url.Error over a url.Error over a deadline",
			err: &url.Error{
				Op: post, URL: plainURL, Err: &url.Error{Op: get, URL: rawURL, Err: os.ErrDeadlineExceeded},
			},
			wantTimeout: true,
		},
		{
			name:        "a wrapper of a url.Error over a deadline",
			err:         fmt.Errorf("call: %w", &url.Error{Op: get, URL: rawURL, Err: os.ErrDeadlineExceeded}),
			wantTimeout: true,
		},
		{name: "a url.Error over EOF", err: &url.Error{Op: get, URL: rawURL, Err: io.EOF}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := urlredact.RedactURLError(tt.err)

			timeout, ok := errors.AsType[interface {
				error
				Timeout() bool
			}](got)

			assert.Equal(t, tt.wantTimeout, ok && timeout.Timeout())

			if tt.wantTimeout {
				require.ErrorIs(t, got, os.ErrDeadlineExceeded)

				temporary, isTemporary := errors.AsType[interface {
					error
					Temporary() bool
				}](got)

				assert.True(t, isTemporary && temporary.Temporary())
			}
		})
	}
}
