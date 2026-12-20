// Package valkeyerr reads the errors of valkey-go through [errors.As] and [errors.Is]. The helpers of valkey-go
// (IsValkeyNil, IsValkeyErr, IsValkeyBusyGroup) compare or assert the error itself, so an error that was wrapped on
// its way is not recognised; these look through the wrapping.
package valkeyerr

import (
	"errors"

	"github.com/valkey-io/valkey-go"
)

// IsNil tells whether err is, or wraps, the nil reply of the store (a missing key).
func IsNil(err error) bool {
	return errors.Is(err, valkey.Nil)
}

// Reply returns the reply error in err, or in an error that wraps it, as valkey.IsValkeyErr does for a bare one. The
// nil reply is one too: tell it apart with [IsNil].
func Reply(err error) (*valkey.ValkeyError, bool) {
	return errors.AsType[*valkey.ValkeyError](err)
}

// IsBusyGroup tells whether err is, or wraps, the BUSYGROUP reply: the consumer group exists already.
func IsBusyGroup(err error) bool {
	reply, ok := Reply(err)

	return ok && reply.IsBusyGroup()
}
