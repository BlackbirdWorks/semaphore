package segmentadmin_test

import (
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

func TestLost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "end of the stream", err: fmt.Errorf("page: %w", io.EOF), want: true},
		{name: "a cut reply", err: io.ErrUnexpectedEOF, want: true},
		{name: "a reset connection", err: &net.OpError{Op: "read", Err: syscall.ECONNRESET}, want: true},
		{name: "another failure", err: io.ErrClosedPipe},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, segmentadmin.Lost(tt.err))
		})
	}
}
