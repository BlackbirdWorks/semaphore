package mongoexporter

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/blackbirdworks/semaphore/internal/usagekit/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// errorClass reduces the error of a call to a class that holds no address, user, database, collection or key (see
// [mongoschema.Reduce]); a bulk whose operations were all refused for good is the [store.ErrReplied] of its code.
func errorClass(err error) error {
	if errors.Is(err, ErrUnacknowledged) {
		return ErrUnacknowledged
	}

	if refused, ok := errors.AsType[refusedAllError](err); ok && !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("bulk refused: %w", store.Replied(strconv.Itoa(refused.code)))
	}

	return fmt.Errorf("mongo call: %w", mongoschema.Reduce(err))
}
