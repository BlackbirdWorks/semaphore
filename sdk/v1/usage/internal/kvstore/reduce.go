package kvstore

import (
	"context"
	"errors"
	"fmt"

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
// the context passes through, an answer of a wrong shape stays, a reply of the server keeps its code word
// ([ErrReplied]) and any other failure is [ErrUnavailable]. The adapter says whether the error is a reply of the
// server, and its text, because only it knows the type of its client library.
func Reduce(ctx context.Context, err error, replied bool, replyText string) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		// the client reports the timeout of the socket, not the end of the context, when the context ended first
		return fmt.Errorf("%w", ctx.Err())
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, ErrUnexpectedReply):
		return err
	case replied:
		return fmt.Errorf("%w %s", ErrReplied, replycode.Of(replyText))
	}

	return ErrUnavailable
}
