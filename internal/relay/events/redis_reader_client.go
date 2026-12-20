package events

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/errlog"
)

// redisReader is the go-redis client of a reader store, with the Close that [DialWithin] needs and the one ping that
// the open makes. This file is the only one of the package that names go-redis next to the usage adapter (which is
// also called redis): [openRedisStore] never writes the type of the client, it hands on what [newRedisReader] returns.
type redisReader struct{ client redis.UniversalClient }

// pingResult is the answer of a ping: the error, and whether it is a reply of the server (with its text).
type pingResult struct {
	err       error
	replyText string
	replied   bool
}

// newRedisReader wraps the result of a dial. A nil client without an error is [errNilClient].
func newRedisReader(client redis.UniversalClient, err error) (redisReader, error) {
	if err != nil {
		return redisReader{}, err
	}

	if client == nil {
		return redisReader{}, errNilClient
	}

	return redisReader{client: client}, nil
}

// Close closes the client; the error of a close is of no use to a caller that is done with the client.
func (r redisReader) Close() { errlog.Warn(context.Background(), "Close", r.client.Close()) }

// ping asks the server for an answer within ctx. A client does not connect when it is made, so this is how an open
// learns that the server is down.
func (r redisReader) ping(ctx context.Context) pingResult {
	err := r.client.Ping(ctx).Err()
	if err == nil {
		return pingResult{}
	}

	reply, replied := errors.AsType[redis.Error](err)
	if replied {
		return pingResult{err: err, replied: true, replyText: reply.Error()}
	}

	return pingResult{err: err}
}
