package redisstore

import (
	"context"
	"errors"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// Check sends PING through the client of the connection: the cheapest authenticated read-only round trip, allowed by
// every ACL that lets the relay read. The error is a [connectcheck.Error]; it holds no address and no secret.
func (s *Store) Check(ctx context.Context) error {
	err := s.client.Ping(ctx).Err()
	if err == nil {
		return nil
	}

	if reply, replied := errors.AsType[redis.Error](err); replied {
		text := reply.Error()

		switch {
		case strings.HasPrefix(text, "NOPERM"):
			return connectcheck.Fail(connectcheck.ClassPermission)
		case refused(text):
			return connectcheck.Fail(connectcheck.ClassAuth)
		}

		return connectcheck.FailBecause(connectcheck.ClassOther, err)
	}

	return connectcheck.FailBecause(connectcheck.Classify(err), err)
}
