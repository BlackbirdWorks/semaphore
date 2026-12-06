package events

import (
	"context"
	"fmt"
	"io"

	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redis"
)

// openRedisStore opens the reader store of a redis exporter: it dials with the dialer of the exporter and reads the
// keys of its prefix. The client does not connect when it is made, so the open pings the server within its context: a
// store that is down fails the open (and the client is closed), not the first query. The client is closed with the
// reader.
func openRedisStore(built *redisexporter.Exporter) openUsageStore {
	return func(ctx context.Context) (usage.Store, io.Closer, error) {
		dial := DialWithin(ctx, func() (redis.Client, error) {
			client, err := built.Dial()
			if err != nil {
				return redis.Client{}, fmt.Errorf("%w", err)
			}

			if client == nil {
				// DialWithin cannot see a nil inside the struct, which has no nil of its own
				return redis.Client{}, errNilClient
			}

			return redis.Client{UniversalClient: client}, nil
		})
		if dial.Err != nil {
			return nil, nil, fmt.Errorf("dial: %w", dial.Err)
		}

		client := dial.Client

		err := client.Ping(ctx)
		if err != nil {
			client.Close()

			return nil, nil, fmt.Errorf("ping: %w", err)
		}

		store, err := redis.New(client.UniversalClient, built.KeyPrefix)
		if err != nil {
			client.Close()

			return nil, nil, fmt.Errorf("usage store of prefix %q: %w", built.KeyPrefix, err)
		}

		return store, closeFunc(client.UniversalClient.Close), nil
	}
}
