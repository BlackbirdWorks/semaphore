package dynamostore_test

import (
	"context"
	"time"
)

// immediate is the pause of a test: none.
func immediate(context.Context, time.Duration) error { return nil }
