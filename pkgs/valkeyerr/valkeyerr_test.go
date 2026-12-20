package valkeyerr_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

const (
	nameOther = "other error"
	nameNone  = "no error"
)

var errBoom = errors.New("boom")

func TestIsNil(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "bare", err: valkey.Nil, want: true},
		{name: "wrapped", err: fmt.Errorf("read the key: %w", valkey.Nil), want: true},
		{name: "wrapped twice", err: fmt.Errorf("a: %w", fmt.Errorf("b: %w", valkey.Nil)), want: true},
		{name: nameOther, err: errBoom},
		{name: nameNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, valkeyerr.IsNil(tt.err))
		})
	}
}

func TestReply(t *testing.T) {
	t.Parallel()

	// an error reply of the server: the same type as valkey.Nil, but not that value
	reply := (*valkey.ValkeyError)(&valkey.ValkeyMessage{})

	tests := []struct {
		err       error
		name      string
		wantReply *valkey.ValkeyError
	}{
		{name: "bare nil reply", err: valkey.Nil},
		{name: "wrapped nil reply", err: fmt.Errorf("x: %w", valkey.Nil)},
		{name: "bare reply error", err: reply, wantReply: reply},
		{name: "wrapped reply error", err: fmt.Errorf("x: %w", reply), wantReply: reply},
		{name: nameOther, err: errBoom},
		{name: nameNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := valkeyerr.Reply(tt.err)
			assert.Equal(t, tt.wantReply != nil, ok)
			assert.Same(t, tt.wantReply, got)
		})
	}
}
