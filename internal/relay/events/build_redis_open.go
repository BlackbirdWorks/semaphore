package events

import (
	"context"
	"fmt"
	"io"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/replycode"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// openRedisStore opens the reader store of a redis exporter: it dials with the dialer of the exporter and reads the
// keys of its prefix. The client does not connect when it is made, so the open pings the server within its context: a
// store that is down fails the open (and the client is closed), not the first query. The client is closed with the
// reader.
func openRedisStore(dialer func() (redis.UniversalClient, error), keyPrefix string) openUsageStore {
	return func(ctx context.Context) (usage.Store, io.Closer, error) {
		dial := DialWithin(ctx, func() (redisReader, error) { return newRedisReader(dialer()) })
		if dial.Err != nil {
			return nil, nil, fmt.Errorf("dial: %w", dial.Err)
		}

		reader := dial.Client

		err := pingClass(ctx, reader.ping(ctx))
		if err != nil {
			reader.Close()

			return nil, nil, fmt.Errorf("ping: %w", err)
		}

		usageStore, err := redisstore.New(
			reader.client,
			redisstore.WithKeyPrefix(keyPrefix),
			redisstore.WithReadTimeout(cloudtimeout.Default),
		)
		if err != nil {
			reader.Close()

			return nil, nil, fmt.Errorf("usage store of prefix %q: %w", keyPrefix, err)
		}

		return usageStore, closeFunc(func() error {
			reader.Close()

			return nil
		}), nil
	}
}

// pingClass reduces the answer of a ping to a class that holds no address: the end of the context of the open passes
// through (an open that ran out of its time is a timeout), a reply of the server is [store.ErrReplied] with its code
// word, and any other failure, a dial or read timeout of the client included, is [store.ErrUnavailable].
func pingClass(ctx context.Context, res pingResult) error {
	switch {
	case res.err == nil:
		return nil
	case ctx.Err() != nil:
		return fmt.Errorf("open ended: %w", ctx.Err())
	case res.replied:
		// the text is that of the reply error
		return fmt.Errorf("read reply: %w", store.Replied(replycode.Of(res.replyText)))
	}

	return store.ErrUnavailable
}
