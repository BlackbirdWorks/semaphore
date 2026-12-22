package valkeystore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// Check makes the client of the connection, if it is not made yet, and sends PING: the cheapest round trip that is
// authenticated and read only, through the client and the settings of the reads. The ACL of the user must grant
// +ping (the retriever page documents it). The error is a [connectcheck.Error] class or one that
// [connectcheck.ClassOf] reads; it holds no address and no secret.
func (s *Store) Check(ctx context.Context) error {
	client, err := s.rawConn(ctx)
	if errors.Is(err, dialkit.ErrCredentials) {
		return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassAuth))
	}

	if err != nil {
		return fmt.Errorf("valkey check: %w", err)
	}

	err = client.Do(ctx, client.B().Ping().Build()).Error()
	if err == nil {
		return nil
	}

	if reply, replied := valkeyerr.Reply(err); replied {
		if refused(reply.Error()) {
			//idioms:allow errtext: checks Redis/Valkey wire reply code after valkeyerr.Reply unwrap
			if strings.HasPrefix(reply.Error(), "NOPERM") {
				return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassPermission))
			}

			return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassAuth))
		}

		return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOther, err))
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassTimeout))
	}

	return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.Classify(err), err))
}
