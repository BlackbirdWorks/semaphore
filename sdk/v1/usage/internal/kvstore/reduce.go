package kvstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
)

// Classes of a failure of a command; each adapter exports the same values. The error text names no adapter: the
// shared store adds "usage <kind> adapter: <operation>" in front of it.
var (
	// ErrUnavailable is the class of a failure that is neither a reply of the server nor the end of the context: a
	// connection that was refused, broke or timed out.
	ErrUnavailable = errors.New("usage: store unavailable")
	// ErrReplied is the class of an error that the server answered (NOPERM, WRONGTYPE, MOVED); the code word follows
	// in the text.
	ErrReplied = errors.New("usage: store replied")
)

// Reduce turns the error of a command into a class that holds no address, key name, prefix or credential: the end of
// the context passes through only when the context of the caller is done (a dial or read timeout of the client with
// a live context is [ErrUnavailable]), an answer of a wrong shape stays, a reply of the server keeps its code word
// ([ErrReplied]) and any other failure is [ErrUnavailable]. The adapter says whether the error is a reply of the
// server, and its text, because only it knows the type of its client library.
func Reduce(ctx context.Context, err error, replied bool, replyText string) error {
	if err == nil {
		return nil
	}

	over := ended(ctx)

	switch {
	case over != nil:
		// the client reports the timeout of the socket, not the end of the context, when the context ended first
		return over
	case errors.Is(err, ErrUnexpectedReply):
		return err
	case replied:
		return fmt.Errorf("%w %s", ErrReplied, replycode.Of(replyText))
	}

	return ErrUnavailable
}

// ended is the error of the context when it is over. A socket that was given the deadline of the context can time out
// a moment before the context itself reports it: a deadline that has passed counts as the end.
func ended(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	deadline, ok := ctx.Deadline()
	if ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}

	return nil
}
