package kvstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/replycode"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Reduce turns the error of a command into a class that holds no address, key name, prefix or credential: the end of
// the context passes through only when the context of the caller is done (a dial or read timeout of the client with
// a live context is [store.ErrUnavailable]), an answer of a wrong shape stays, a reply of the server keeps its code
// word ([store.ErrReplied]) and any other failure is [store.ErrUnavailable]. The adapter says whether the error is a
// reply of the server, and its text, because only it knows the type of its client library.
func Reduce(ctx context.Context, err error, replied bool, replyText string) error {
	if err == nil {
		return nil
	}

	over := ended(ctx)

	switch {
	case over != nil:
		// the client reports the timeout of the socket, not the end of the context, when the context ended first
		return over
	case errors.Is(err, store.ErrUnexpectedReply):
		return err
	case replied:
		// the text is that of the reply error
		return sameTextError{store.Replied(replycode.Of(replyText))}
	}

	return store.ErrUnavailable
}

// ended is the error of the context when it is over. A socket that was given the deadline of the context can time out
// a moment before the context itself reports it: a deadline that has passed counts as the end.
func ended(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("context ended: %w", err)
	}

	deadline, ok := ctx.Deadline()
	if ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}

	return nil
}

// sameTextError is the class error with its own text: the text of a class is what the users of the store read, and
// the code word of the reply is all of it.
type sameTextError struct{ err error }

// Error implements error.
func (e sameTextError) Error() string { return e.err.Error() }

// Unwrap returns the class error.
func (e sameTextError) Unwrap() error { return e.err }
