package storekit

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

const (
	// DefaultRereads is how many times a key-value store reads a batch again, after the first attempt, when a value
	// grew while it was read.
	DefaultRereads = 3
	// MaxRereads is the most that a connection may ask for.
	MaxRereads = 10
	// MaxRereadBackoff is the longest pause between two attempts that a connection may ask for.
	MaxRereadBackoff = 10 * time.Second
)

// ErrRereadOutOfBounds is the refusal of a retry count or a backoff outside its bounds.
var ErrRereadOutOfBounds = errors.New("the read retry is out of bounds")

// RereadLimits checks the retry setting of a connection and returns the number of retries after the first attempt:
// nil means [DefaultRereads], zero means no retry. A negative or too large count, and a negative or too long backoff,
// are refused with [ErrRereadOutOfBounds].
func RereadLimits(retry *int, backoff time.Duration) (int, error) {
	if backoff < 0 || backoff > MaxRereadBackoff {
		return 0, fmt.Errorf("%w: backoff must be from 0 to %s", ErrRereadOutOfBounds, MaxRereadBackoff)
	}

	if retry == nil {
		return DefaultRereads, nil
	}

	if *retry < 0 || *retry > MaxRereads {
		return 0, fmt.Errorf("%w: retry must be from 0 to %d", ErrRereadOutOfBounds, MaxRereads)
	}

	return *retry, nil
}

// Reread calls read, and again when again says its error is worth it, up to retries more times (one attempt when
// retries is zero or less). Between two attempts it waits backoff, or not at all when that is zero; the wait ends at
// once when ctx ends, and its error (wrapping the cause of ctx) is returned, so the attempts never outlast the
// deadline of ctx. Each attempt after the first is counted with [objectstore.CountReread]. It returns the error of the
// last attempt.
func Reread(ctx context.Context, retries int, backoff time.Duration, again func(error) bool, read func() error) error {
	for attempt := 0; ; attempt++ {
		err := read()
		if err == nil || !again(err) || attempt >= retries {
			return err
		}

		if backoff > 0 {
			waitErr := ctxwait.Sleep(ctx, backoff)
			if waitErr != nil {
				return fmt.Errorf("pause before the next read: %w", waitErr)
			}
		}

		objectstore.CountReread(ctx)
	}
}
