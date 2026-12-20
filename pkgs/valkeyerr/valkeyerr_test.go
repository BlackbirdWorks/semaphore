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

var (
	errBoom     = errors.New("boom")
	errBusyText = errors.New("BUSYGROUP in a plain error")
)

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

	tests := []struct {
		err       error
		name      string
		wantText  string
		wantReply bool
	}{
		{name: "bare nil reply", err: valkey.Nil, wantReply: true, wantText: valkey.Nil.Error()},
		{
			name:      "wrapped nil reply",
			err:       fmt.Errorf("x: %w", valkey.Nil),
			wantReply: true,
			wantText:  valkey.Nil.Error(),
		},
		{name: nameOther, err: errBoom},
		{name: nameNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reply, ok := valkeyerr.Reply(tt.err)
			assert.Equal(t, tt.wantReply, ok)

			if tt.wantReply {
				assert.Equal(t, tt.wantText, reply.Error())
			}
		})
	}
}

func TestIsBusyGroup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "nil reply", err: valkey.Nil},
		{name: nameOther, err: errBusyText},
		{name: nameNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, valkeyerr.IsBusyGroup(tt.err))
		})
	}
}
