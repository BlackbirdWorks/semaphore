package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// Check sends PING through the client of the connection: the cheapest authenticated read-only round trip. The ACL of
// the user must grant +ping (the retriever page documents it). The error is a [connectcheck.Error]; it holds no
// address and no secret.
func (s *Store) Check(ctx context.Context) error {
	err := s.client.Ping(ctx).Err()
	if err == nil {
		return nil
	}

	if reply, replied := errors.AsType[redis.Error](err); replied {
		text := reply.Error()

		switch {
		case strings.HasPrefix(text, "NOPERM"):
			return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassPermission))
		case refused(text):
			return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassAuth))
		}

		return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOther, err))
	}

	return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.Classify(err), err))
}
