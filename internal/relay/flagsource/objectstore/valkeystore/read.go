package valkeystore

import (
	"context"
	"errors"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// batchSize is the most keys that one batch asks for.
const batchSize = 1000

// notString marks the planned length of a key that holds no string.
const notString = -1

// answer is what a key gave: its value, or nothing when it is gone or holds no string.
type answer struct {
	key   string
	value []byte
	end   int64 // the last byte that was asked for
	ok    bool
}

// values reads the string values of keys, in order, and hands each one that exists to visit. A key that is gone, or
// that holds no string, is left out. For each batch of keys (at most 1000, one DoMulti each) the lengths are asked
// first (STRLEN) and added to a running total: when the total passes limit the read is [objectstore.ErrTooLarge], and
// no value of that batch is read. The values are then read with GETRANGE key 0 <planned length>, so the server sends at
// most one byte more than planned for a key, whatever happens to the value in between: one that is longer is
// [ErrChanged], to be read again at the next poll. The bytes received by a read are therefore at most limit plus one
// byte for each key, and one batch holds no more. The client sends a batch pipelined or not, as the connection says.
func (s *Store) values(
	ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error,
) error {
	if len(keys) == 0 {
		return nil
	}

	client, err := s.conn(ctx)
	if err != nil {
		return err
	}

	limit = max(limit, 0)
	total := int64(0)

	for start := 0; start < len(keys); start += batchSize {
		batch := keys[start:min(start+batchSize, len(keys))]

		var taken int64

		// a value that grew between its length and its read: ask for the lengths again, as the connection allows (each
		// attempt receives at most the limit plus one byte for each key)
		err = storekit.Reread(ctx, s.retries, s.backoff, func(err error) bool { return errors.Is(err, ErrChanged) },
			func() error {
				var readErr error

				taken, readErr = readBatch(ctx, client, batch, limit-total, visit)

				return readErr
			})
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Cause(ctx)) {
				return classify(ctx, err) // the pause between two attempts ended with the context
			}

			return exhausted(err)
		}

		total += taken
	}

	return nil
}

// readBatch is the lengths of a batch, and then its values when the lengths fit in room bytes; it returns the bytes
// that the values took, which are charged to the next batch.
func readBatch(
	ctx context.Context, client valkey.Client, batch []string, room int64, visit func(key string, value []byte) error,
) (int64, error) {
	sizes, err := lengths(ctx, client, batch)
	if err != nil {
		return 0, err
	}

	planned, held := int64(0), 0

	for _, size := range sizes {
		planned += max(size, 0)

		if size != notString {
			held++
		}
	}

	if planned > room {
		return 0, objectstore.ErrTooLarge
	}

	if held == 0 {
		return 0, nil
	}

	// a value may be longer than planned by its share of the room that the lengths left: the bytes of a read stay
	// within the limit, and a value that changed a little is read whole
	share := (room - planned) / int64(held)

	return fetch(ctx, client, batch, sizes, func(size int64) int64 { return size + share }, visit)
}

// lengths is the STRLEN of each key in one batch; [notString] for a key that holds no string.
func lengths(ctx context.Context, client valkey.Client, keys []string) ([]int64, error) {
	cmds := make(valkey.Commands, len(keys))
	for i, key := range keys {
		cmds[i] = client.B().Strlen().Key(key).Build()
	}

	sizes := make([]int64, len(keys))

	for i, res := range client.DoMulti(ctx, cmds...) {
		size, err := res.AsInt64()

		switch {
		case err == nil:
			sizes[i] = size
		case isWrongType(err):
			sizes[i] = notString
		default:
			return nil, classify(ctx, err)
		}
	}

	return sizes, nil
}

// fetch is the GETRANGE of each key that holds a string, up to the byte that endOf gives for its length, in one batch;
// the values that exist go to visit in the order of the keys, after every answer was checked. An empty reply is a key
// that is gone or a value that is empty: one more batch (EXISTS, then GETRANGE again) tells which.
func fetch(
	ctx context.Context, client valkey.Client, keys []string, sizes []int64, endOf func(size int64) int64,
	visit func(key string, value []byte) error,
) (int64, error) {
	var (
		asked []string
		ends  []int64
		cmds  valkey.Commands
	)

	for i, key := range keys {
		if sizes[i] == notString {
			continue
		}

		end := endOf(sizes[i])

		asked, ends = append(asked, key), append(ends, end)
		cmds = append(cmds, client.B().Getrange().Key(key).Start(0).End(end).Build())
	}

	answers := make([]answer, 0, len(asked))

	for i, res := range client.DoMulti(ctx, cmds...) {
		value, err := res.AsBytes()

		switch {
		case err == nil && int64(len(value)) > ends[i]:
			return 0, errChanged() // nothing was handed to visit: the batch is read again
		case err == nil:
			answers = append(answers, answer{key: asked[i], value: value, end: ends[i], ok: true})
		case valkeyerr.IsNil(err), isWrongType(err):
			answers = append(answers, answer{key: asked[i]}) // gone, or no string
		default:
			return 0, classify(ctx, err)
		}
	}

	err := checkEmpty(ctx, client, answers)
	if err != nil {
		return 0, err
	}

	taken := int64(0)

	for _, one := range answers {
		if !one.ok {
			continue
		}

		visitErr := visit(one.key, one.value)
		if visitErr != nil {
			return 0, visitErr
		}

		taken += int64(len(one.value))
	}

	return taken, nil
}

// checkEmpty tells, for the answers with an empty value, whether the key is there (an empty value) or gone: one batch
// for all of them, and none when no answer is empty. The batch asks EXISTS first and then the GETRANGE again, because
// a key that was gone at the first GETRANGE can be written before the EXISTS runs: its EXISTS is then 1, and without
// the second read the value would be served as empty. A second read that is not empty is a value that was written
// while the batch was read: [ErrChanged], the batch is read again (a key that is gone again, or that holds no string,
// is gone).
//
// One case stays: a key that is absent at the first GETRANGE, then gets a non-empty SET before the EXISTS, and a DEL
// before the second GETRANGE, is returned as an empty value that never existed. It needs two writes inside one round
// trip, and the caller treats empty bytes as the transient problem "the object is empty": it keeps the flags it
// serves and the next poll corrects it (TestSource_Poll_AProblemStaysInItsFlagSet, row "a flag file is empty"). It is
// accepted because the only atomic forms are MULTI and EVAL_RO, which a +@read ACL user usually lacks.
func checkEmpty(ctx context.Context, client valkey.Client, answers []answer) error {
	var (
		index []int
		cmds  valkey.Commands
	)

	for i, one := range answers {
		if one.ok && len(one.value) == 0 {
			index = append(index, i)
			cmds = append(cmds, client.B().Exists().Key(one.key).Build(),
				client.B().Getrange().Key(one.key).Start(0).End(one.end).Build())
		}
	}

	if len(cmds) == 0 {
		return nil
	}

	replies := client.DoMulti(ctx, cmds...)

	for i, which := range index {
		count, err := replies[2*i].AsInt64()
		if err != nil {
			return classify(ctx, err)
		}

		again, err := replies[2*i+1].AsBytes()

		switch {
		case err == nil && len(again) > 0:
			return errChanged()
		case err == nil, valkeyerr.IsNil(err):
			answers[which].ok = count > 0
		case isWrongType(err):
			answers[which].ok = false
		default:
			return classify(ctx, err)
		}
	}

	return nil
}

// errChanged is the failure of a value that grew between the question of its length and its read.
func errChanged() error {
	return &objectstore.FetchError{Err: ErrChanged, Reason: objectstore.ReasonError, Retryable: true}
}
