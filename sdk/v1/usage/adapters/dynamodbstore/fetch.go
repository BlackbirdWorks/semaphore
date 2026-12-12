package dynamodbstore

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	// keyChunk is the most keys of one BatchGetItem (the limit of DynamoDB).
	keyChunk = 100
	// maxParallel is the most calls of one read that run at once.
	maxParallel = 32
	// maxBatchRounds is the most times one chunk of keys is sent: the first time and the repeats of the keys that the
	// service did not process.
	maxBatchRounds = 6
	// maxProjected is the most flags of one shard that a read of named keys projects: with more, it reads the whole map.
	maxProjected = 16
	// batchPause is the wait before the first repeat of a chunk; it grows with each round.
	batchPause = 25 * time.Millisecond
)

// errPanic is the failure of a call that panicked in the client.
var errPanic = fmt.Errorf("%w: a call panicked", store.ErrUnexpectedReply)

// errUnprocessed is the failure of a read whose keys the service kept answering "unprocessed": the answer would be a
// silent undercount, so the read fails.
var errUnprocessed = fmt.Errorf("%w: keys left unprocessed", store.ErrUnavailable)

type item = map[string]types.AttributeValue

// queryAll sends the query and every page that follows it (LastEvaluatedKey) and calls each with every item, until
// each says stop. A failure is reduced to a class.
func (s *Store) queryAll(ctx context.Context, input *dynamodb.QueryInput, each func(item) bool) error {
	for {
		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		out, err := s.client.Query(ctx, input)
		if err != nil {
			return reduced(err)
		}

		if out == nil {
			return fmt.Errorf("%w", store.ErrUnexpectedReply)
		}

		for _, held := range out.Items {
			if !each(held) {
				return nil
			}
		}

		if len(out.LastEvaluatedKey) == 0 {
			return nil
		}

		next := *input
		next.ExclusiveStartKey = out.LastEvaluatedKey
		input = &next
	}
}

// partitionQuery is the query of every live item of a partition of the table, read consistently.
func (s *Store) partitionQuery(partition string, now int64) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:                aws.String(s.table),
		KeyConditionExpression:   aws.String(partitionEq),
		FilterExpression:         aws.String(filterLive),
		ProjectionExpression:     aws.String(nameProject),
		ExpressionAttributeNames: names(),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			valP: strAttr(partition), valNow: numAttr(now),
		},
		ConsistentRead: aws.Bool(true),
	}
}

// projectFlags makes the query return, of the counters, only the entries of the flags (at most [maxProjected]: more
// than that reads the whole map, so that the expression stays short). The placeholders that the projection does not use
// are dropped, as DynamoDB refuses a request with a name it does not use.
func projectFlags(input *dynamodb.QueryInput, flags []string) {
	if len(flags) > maxProjected {
		return
	}

	paths := make([]string, len(flags))
	attrNames := map[string]string{
		"#pk": dynamoschema.AttrPK, nameCounts: dynamoschema.AttrCounts, nameCondExp: dynamoschema.AttrExp,
	}

	for i, flag := range flags {
		placeholder := "#f" + strconv.Itoa(i)
		attrNames[placeholder] = flag
		paths[i] = nameCounts + "." + placeholder
	}

	input.ProjectionExpression = aws.String("#pk, #exp, " + strings.Join(paths, ", "))
	input.ExpressionAttributeNames = attrNames
}

// batchGet reads the keys in chunks of [keyChunk] (a task for each chunk, for [runAll]) and calls each with every item
// that comes back. The keys that the service leaves unprocessed are sent again, at most [maxBatchRounds] times in all;
// a remainder after that fails the read.
func (s *Store) batchGet(keys []item, each func(item)) []func(context.Context) error {
	return s.batchGetRead(keys, true, each)
}

// batchGetRead is [Store.batchGet] with the choice of a strongly consistent read (one read unit for each key) or an
// eventually consistent one (half).
func (s *Store) batchGetRead(keys []item, consistent bool, each func(item)) []func(context.Context) error {
	var tasks []func(context.Context) error

	for chunk := range chunksOf(keys) {
		tasks = append(tasks, func(ctx context.Context) error { return s.getChunk(ctx, chunk, consistent, each) })
	}

	return tasks
}

func (s *Store) getChunk(ctx context.Context, keys []item, consistent bool, each func(item)) error {
	pending := keys

	for round := range maxBatchRounds {
		if round > 0 {
			err := pause(ctx, time.Duration(round)*batchPause)
			if err != nil {
				return err
			}
		}

		out, err := s.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
			RequestItems: map[string]types.KeysAndAttributes{s.table: {
				Keys:                     pending,
				ConsistentRead:           aws.Bool(consistent),
				ProjectionExpression:     aws.String(nameProject),
				ExpressionAttributeNames: names(),
			}},
		})
		if err != nil {
			return reduced(err)
		}

		if out == nil {
			return fmt.Errorf("%w", store.ErrUnexpectedReply)
		}

		for _, held := range out.Responses[s.table] {
			each(held)
		}

		pending = out.UnprocessedKeys[s.table].Keys
		if len(pending) == 0 {
			return nil
		}
	}

	return fmt.Errorf("%w", errUnprocessed)
}

// pause waits d or until the context ends, whichever is first.
func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w", ctx.Err())
	}
}

// chunksOf splits the keys into the chunks of one call.
func chunksOf(keys []item) func(yield func([]item) bool) {
	return func(yield func([]item) bool) {
		for start := 0; start < len(keys); start += keyChunk {
			if !yield(keys[start:min(start+keyChunk, len(keys))]) {
				return
			}
		}
	}
}

// runAll runs the tasks, at most [maxParallel] at once, and returns the first error (the others are cancelled). Every
// goroutine is over when it returns, on every path; a task that panics is an error of the read, never a crash.
func runAll(ctx context.Context, tasks []func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg      sync.WaitGroup
		once    sync.Once
		failure error
	)

	fail := func(err error) {
		once.Do(func() {
			failure = err

			cancel()
		})
	}

	slots := make(chan struct{}, maxParallel)

launch:
	for _, task := range tasks {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break launch
		}

		wg.Go(func() {
			defer func() { <-slots }()

			err := guarded(func() error { return task(ctx) })
			if err != nil {
				fail(err)
			}
		})
	}

	wg.Wait()

	if failure != nil {
		return failure
	}

	return wrapContext(ctx)
}

// guarded runs the call and turns a panic in it (in the client) into [errPanic], with no word of the panic value.
func guarded(call func() error) (err error) {
	defer func() {
		if recover() != nil {
			err = errPanic
		}
	}()

	return call()
}

// wrapContext is the error of the context that has ended, nil while it has not.
func wrapContext(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}
