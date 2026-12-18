package connectcheck_test

import (
	"errors"
	"fmt"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// An error whose tree holds a [net.OpError] without a cause is read by every entry point of the package without a
// panic: the class and the text come back, wherever the empty error sits (a branch of a join, a nested cause, a wrap).
func TestEntryPoints_CauselessOpErrorInTree(t *testing.T) {
	t.Parallel()

	valid := &net.OpError{Op: opConnect, Net: netTCP, Err: testError("boom")}
	empty := &net.OpError{Op: opRead}
	alert := &net.OpError{Op: "remote error", Err: testError("remote error: tls: bad certificate")}

	deep := &net.OpError{Err: &net.OpError{Err: &net.OpError{Err: new(net.OpError)}}}

	tests := map[string]struct {
		err       error
		wantClass connectcheck.Class
	}{
		"join of valid then empty": {err: errors.Join(valid, empty), wantClass: connectcheck.ClassOther},
		"join of empty then valid": {err: errors.Join(empty, valid), wantClass: connectcheck.ClassOther},
		"nested empty cause": {
			err:       &net.OpError{Op: opConnect, Err: new(net.OpError)},
			wantClass: connectcheck.ClassOther,
		},
		"three levels deep": {err: deep, wantClass: connectcheck.ClassOther},
		"behind a wrap": {
			err:       fmt.Errorf("dial: %w", errors.Join(valid, fmt.Errorf("x: %w", empty))),
			wantClass: connectcheck.ClassOther,
		},
		"a peer alert beside empty":    {err: errors.Join(alert, empty), wantClass: connectcheck.ClassTLS},
		"an empty beside a peer alert": {err: errors.Join(empty, alert), wantClass: connectcheck.ClassTLS},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.NotPanics(t, func() {
				assert.Equal(t, tt.wantClass, connectcheck.Classify(tt.err))
				assert.Equal(t, tt.wantClass, connectcheck.ClassOf(tt.err))
				assert.NotEmpty(t, connectcheck.Describe(tt.err))
				assert.NotEmpty(t, connectcheck.FailBecause(tt.wantClass, tt.err).Error())
				assert.NotEmpty(t, connectcheck.Detail(connectcheck.FailBecause(tt.wantClass, tt.err)))
				assert.NotEmpty(t, connectcheck.Tag(errClosing, tt.err).Error())
				assert.NotEmpty(t, connectcheck.Wrap(tt.err, tt.wantClass).Error())
				assert.NotEmpty(t, connectcheck.Fixed(tt.err).Error())
			})
		})
	}
}
