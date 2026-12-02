package redisstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

// assemble reads every key under prefix and returns one JSON object: the key without the prefix is the name of a flag,
// its value the flag, sorted by name. A value that is not JSON fails the whole document. A key that is gone when it is
// read, or that holds no string, is left out. No key at all is [objectstore.ErrNotFound]: the flags are not there yet
// (or the prefix is wrong), which is not the same as a flag file with no flag. A document of more than limit bytes is
// [objectstore.ErrTooLarge].
func (s *Store) assemble(ctx context.Context, prefix string, limit int64) ([]byte, error) {
	keys, err := s.scan(ctx, prefix)
	if err != nil {
		return nil, err
	}

	var doc bytes.Buffer

	doc.WriteByte('{')

	flags := 0

	for _, key := range keys {
		value, found, readErr := s.read(ctx, key)
		if readErr != nil {
			return nil, readErr
		}

		if !found {
			continue
		}

		name, nameErr := json.Marshal(strings.TrimPrefix(key, prefix))
		if nameErr != nil {
			return nil, &objectstore.FetchError{
				Err: fmt.Errorf("%w", ErrNotJSON), Reason: objectstore.ReasonError, Retryable: true,
			}
		}

		if flags > 0 {
			doc.WriteByte(',')
		}

		doc.Write(name)
		doc.WriteByte(':')

		compactErr := json.Compact(&doc, value)
		if compactErr != nil {
			return nil, &objectstore.FetchError{
				Err: fmt.Errorf("%w", ErrNotJSON), Reason: objectstore.ReasonError, Retryable: true,
			}
		}

		if int64(doc.Len()) > max(limit, 0) {
			return nil, objectstore.ErrTooLarge
		}

		flags++
	}

	if flags == 0 {
		return nil, objectstore.ErrNotFound
	}

	doc.WriteByte('}')

	return doc.Bytes(), nil
}
