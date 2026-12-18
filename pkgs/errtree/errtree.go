// Package errtree answers questions about the whole tree of an error (every cause, every branch of [errors.Join] and of
// a multi-wrap), for the packages that read the text of a foreign error.
package errtree

import (
	"errors"
	"net"
	"slices"
)

// Any tells whether match is true for any error of the tree of err, err included.
func Any(err error, match func(error) bool) bool {
	if err == nil {
		return false
	}

	if match(err) {
		return true
	}

	if branches, ok := Branches(err); ok {
		return slices.ContainsFunc(branches, func(branch error) bool { return Any(branch, match) })
	}

	return Any(errors.Unwrap(err), match)
}

// Branches are the errors that err wraps, when it wraps many (Unwrap() []error).
func Branches(err any) ([]error, bool) {
	multi, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return nil, false
	}

	return multi.Unwrap(), true
}

// Causeless tells whether any error of the tree of err is a [net.OpError] without a cause: the one error of the
// standard library whose text can not be read, because its Error method dereferences the nil cause (and so does the
// one of every error that holds it, unless that one cached its text).
func Causeless(err error) bool {
	return Any(err, func(node error) bool {
		opErr, ok := OpError(node)

		return ok && (opErr == nil || opErr.Err == nil)
	})
}

// OpError is err as a [net.OpError], when it is one itself: a tree is walked node by node, where [errors.As] goes down
// the chain.
func OpError(err any) (*net.OpError, bool) {
	opErr, ok := err.(*net.OpError)

	return opErr, ok
}
