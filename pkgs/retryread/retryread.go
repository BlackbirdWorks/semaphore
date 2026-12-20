// Package retryread repeats an idempotent read that failed with an error that a caller names as worth another try. It
// never sleeps: the context of the caller bounds the repeats, and each failed attempt is reported to the caller.
package retryread

import (
	"context"
)

// Policy says which failures are tried again and how often.
type Policy struct {
	// Retryable tells whether an error is worth another attempt.
	Retryable func(err error) bool
	// Before runs before every attempt, the first included; an error stops the loop and is returned.
	Before func() error
	// Failed runs after each failed attempt, with the number of the attempt (from 1), its error and whether another
	// attempt follows. The flag is the decision of the loop itself, so the hook never repeats the rule.
	Failed func(attempt int, err error, retrying bool)
	// Retries is the number of extra attempts after the first one; zero or less means one attempt.
	Retries int
}

// Run calls read until it succeeds, fails with an error that is not retryable, the extra attempts are used up, or ctx
// ended. It returns the number of attempts made and the last error: when ctx ended between two attempts it is the
// error of the last attempt, the one that says what the call met. The caller keeps the result of read in a variable.
func Run(ctx context.Context, policy Policy, read func(ctx context.Context) error) (int, error) {
	var (
		err      error
		attempts int
	)

	for attempts <= max(policy.Retries, 0) {
		if policy.Before != nil {
			err = policy.Before()
			if err != nil {
				return attempts, err
			}
		}

		attempts++

		err = read(ctx)
		if err == nil {
			return attempts, nil
		}

		retrying := attempts <= max(policy.Retries, 0) && policy.Retryable != nil && policy.Retryable(err) &&
			ctx.Err() == nil

		if policy.Failed != nil {
			policy.Failed(attempts, err, retrying)
		}

		if !retrying {
			break
		}
	}

	return attempts, err
}
