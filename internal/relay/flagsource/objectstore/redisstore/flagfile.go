package redisstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// assemble reads every key under prefix and returns one JSON object: the key without the prefix is the name of a flag,
// its value the flag, sorted by name. A value that is not JSON fails the whole document. A key that is gone when it is
// read, or that holds no string, is left out. No key at all is an empty object: the newest state is that there is no
// flag, as it is for GO Feature Flag. A document of more than limit bytes is [objectstore.ErrTooLarge].
func (s *Store) assemble(ctx context.Context, prefix string, limit int64) ([]byte, error) {
	keys, err := s.scan(ctx, prefix)
	if err != nil {
		return nil, err
	}

	doc := storekit.NewFlagDocument(prefix, limit)

	err = s.values(ctx, keys, limit, func(key string, value []byte) error {
		addErr := doc.Add(key, value)
		if errors.Is(addErr, storekit.ErrFlagNotJSON) {
			return errNotJSON()
		}

		if addErr != nil {
			return fmt.Errorf("flag file: %w", addErr)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return doc.Bytes(), nil
}

// errNotJSON is the failure of a value that is no JSON: retryable, and with no text of the value.
func errNotJSON() error {
	return &objectstore.FetchError{Err: fmt.Errorf("%w", ErrNotJSON), Reason: objectstore.ReasonError, Retryable: true}
}
