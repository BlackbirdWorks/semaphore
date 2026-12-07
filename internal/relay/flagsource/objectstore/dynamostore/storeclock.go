package dynamostore

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// storeClockMiddleware is the name of the middleware that reads the Date header of an answer.
const storeClockMiddleware = "SemaphoreStoreClock"

// storeClock collects the time the service gives in the Date header of the answers of one pass. The header has a
// resolution of one second and is the time at which the service sent the answer, so it is never later than the moment
// the relay had the data. The pass takes the EARLIEST time of its calls (the failed attempts of the SDK retryer
// included), so that the time it gives the delta set is never later than the moment any of the data was read. It is
// safe for concurrent use, though a pass calls one at a time.
type storeClock struct {
	earliest time.Time
	mu       sync.Mutex
	has      bool
}

// option is the per-call option of the SDK that adds the middleware to that call only, never to the client.
func (c *storeClock) option(opts *dynamodb.Options) {
	opts.APIOptions = append(opts.APIOptions, func(stack *middleware.Stack) error {
		return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc(storeClockMiddleware,
			func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler,
			) (middleware.DeserializeOutput, middleware.Metadata, error) {
				out, meta, err := next.HandleDeserialize(ctx, in)

				if resp, ok := out.RawResponse.(*smithyhttp.Response); ok {
					c.observe(resp.Header.Get("Date"))
				}

				if err != nil {
					return out, meta, fmt.Errorf("store clock: %w", err)
				}

				return out, meta, nil
			}), middleware.Before)
	})
}

// observe takes the Date header of one answer; a missing or unreadable one is ignored.
func (c *storeClock) observe(header string) {
	moment, err := http.ParseTime(header)
	if err != nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.has || moment.Before(c.earliest) {
		c.earliest, c.has = moment, true
	}
}

// now is the store time of the pass in UTC milliseconds, and false when no answer carried one.
func (c *storeClock) now() (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.earliest.UnixMilli(), c.has
}
