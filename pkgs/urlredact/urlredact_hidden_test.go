package urlredact_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// hider shows a text of its own and hides the error that it wraps.
type hider struct{ cause error }

func (hider) Error() string   { return "failed" }
func (h hider) Unwrap() error { return h.cause }

// A wrapper whose text hides a cause that quotes a URL does not make the tree safe: the cause is reduced all the same,
// whether the wrapper holds it alone or in a join.
func TestRedactURLError_WrapperHidingAURLText(t *testing.T) {
	t.Parallel()

	marker := testsecret.Decode("U0VDUkVUTUFSS0VSLWhpZGRlbg==")
	quoted := message("get https://h.example/a?sig=" + marker + " refused")

	tests := []struct {
		err  error
		name string
	}{
		{name: "one wrapper over the text", err: hider{cause: quoted}},
		{name: "two wrappers over the text", err: hider{cause: hider{cause: quoted}}},
		{name: "a wrapper in a join", err: errors.Join(message("x"), hider{cause: quoted})},
		{name: "a join under a wrapper", err: hider{cause: errors.Join(message("x"), quoted)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, redact := range []func(error) error{urlredact.RedactURLError, urlredact.RedactSecretPathError} {
				got := redact(tt.err)

				require.Error(t, got)
				walk(got, func(node error) { assert.NotContains(t, node.Error(), marker, "%T", node) })
			}

			assert.NotContains(t, urlredact.ErrorText(tt.err), marker)
		})
	}
}
