package dynamoitems

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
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
	// MaxParallel is the most calls of one read that run at once.
	MaxParallel = 32
	// MaxBatchRounds is the most times one chunk of keys is sent: the first time and the repeats of the keys that the
	// service did not process.
	MaxBatchRounds = 6
	// maxProjected is the most flags of one shard that a read of named keys projects: with more, it reads the whole map.
	maxProjected = 16
	// BatchPause is the base of the wait before a repeat of a chunk: the wait of repeat n (from 1) is at most
	// BatchPause*2^(n-1) and at least half of that (see [Reader.Wait]).
	BatchPause = 25 * time.Millisecond
	// jitterDivisor makes the lower bound of a wait the half of its ceiling.
	jitterDivisor = 2
)

// errPanic is the failure of a call that panicked in the client.
var errPanic = fmt.Errorf("%w: a call panicked", store.ErrUnexpectedReply)

// ErrUnprocessed is the failure of a read whose keys the service kept answering "unprocessed": the answer would be a
// silent undercount, so the read fails.
var ErrUnprocessed = fmt.Errorf("%w: keys left unprocessed", store.ErrUnavailable)

// Client is what the reads need of the DynamoDB client: two calls.
type Client interface {
	Query(
		ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.QueryOutput, error)
	BatchGetItem(
		ctx context.Context, params *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
}

// Reader is the client, the table and the clock of one adapter, with the calls that every read of the table makes.
type Reader struct {
	Client Client
	// Now is the clock that tells which items have expired.
	Now func() time.Time
	// Wait waits d or until ctx ends, between the repeats of a chunk; nil is [Pause]. A test gives one that records d
	// and returns at once.
	Wait  func(ctx context.Context, d time.Duration) error
	Table string
}

// backoff is the wait before repeat n (from 1) of a chunk: exponential, BatchPause*2^(n-1), with jitter that takes
// the wait to a point of the upper half of that: it lies in [ceiling/2, ceiling], and the ceilings of the five repeats
// are 25, 50, 100, 200 and 400 ms. (Before it was n*BatchPause, 25 to 125 ms, with no jitter.)
func backoff(repeat int) time.Duration {
	ceiling := BatchPause << (repeat - 1)
	half := ceiling / jitterDivisor

	return half + spread(half)
}

// spread is a random duration in [0, limit], from the random source of the operating system (the public module of the
// usage client imports nothing but the standard library and its own family). A source that fails gives none.
func spread(limit time.Duration) time.Duration {
	n, err := rand.Int(rand.Reader, big.NewInt(int64(limit)+1))
	if err != nil {
		return 0
	}

	return time.Duration(n.Int64())
}

// Instant is the clock reading in whole Unix seconds: an item is live while its "exp" is after it.
func (s Reader) Instant() int64 { return s.Now().UTC().Unix() }

// Reduced is the class of the error of the client.
func Reduced(err error) error { return fmt.Errorf("%w", dynamoschema.Reduce(err)) }

// Item is one DynamoDB item.
type Item = map[string]types.AttributeValue

// QueryAll sends the query and every page that follows it (LastEvaluatedKey) and calls each with every item, until
// each says stop. A failure is Reduced to a class.
func (s Reader) QueryAll(ctx context.Context, input *dynamodb.QueryInput, each func(Item) bool) error {
	for {
		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		out, err := s.Client.Query(ctx, input)
		if err != nil {
			return Reduced(err)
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

// PartitionQuery is the query of every live item of a partition of the table, read consistently.
func (s Reader) PartitionQuery(partition string, now int64) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:                aws.String(s.Table),
		KeyConditionExpression:   aws.String(PartitionEq),
		FilterExpression:         aws.String(FilterLive),
		ProjectionExpression:     aws.String(NameProject),
		ExpressionAttributeNames: Names(),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			ValP: StrAttr(partition), ValNow: NumAttr(now),
		},
		ConsistentRead: aws.Bool(true),
	}
}

// ProjectFlags makes the query return, of the counters, only the entries of the flags (at most [maxProjected]: more
// than that reads the whole map, so that the expression stays short). The placeholders that the projection does not use
// are dropped, as DynamoDB refuses a request with a name it does not use.
func ProjectFlags(input *dynamodb.QueryInput, flags []string) {
	if len(flags) > maxProjected {
		return
	}

	paths := make([]string, len(flags))
	attrNames := map[string]string{
		"#pk": dynamoschema.AttrPK, NameCounts: dynamoschema.AttrCounts, NameCondExp: dynamoschema.AttrExp,
	}

	for i, flag := range flags {
		placeholder := "#f" + strconv.Itoa(i)
		attrNames[placeholder] = flag
		paths[i] = NameCounts + "." + placeholder
	}

	input.ProjectionExpression = aws.String("#pk, #exp, " + strings.Join(paths, ", "))
	input.ExpressionAttributeNames = attrNames
}

// BatchGet reads the keys in chunks of [keyChunk] (a task for each chunk, for [RunAll]) and calls each with every item
// that comes back. The keys that the service leaves unprocessed are sent again, at most [MaxBatchRounds] times in all;
// a remainder after that fails the read.
func (s Reader) BatchGet(keys []Item, each func(Item)) []func(context.Context) error {
	return s.BatchGetRead(keys, true, each)
}

// BatchGetRead is [Reader.BatchGet] with the choice of a strongly consistent read (one read unit for each key) or an
// eventually consistent one (half).
func (s Reader) BatchGetRead(keys []Item, consistent bool, each func(Item)) []func(context.Context) error {
	var tasks []func(context.Context) error

	for chunk := range ChunksOf(keys) {
		tasks = append(tasks, func(ctx context.Context) error { return s.GetChunk(ctx, chunk, consistent, each) })
	}

	return tasks
}

// GetChunk reads one chunk of keys, with the repeats of the keys that the service leaves unprocessed.
func (s Reader) GetChunk(ctx context.Context, keys []Item, consistent bool, each func(Item)) error {
	pending := keys

	for round := range MaxBatchRounds {
		if round > 0 {
			err := s.wait(ctx, backoff(round))
			if err != nil {
				return err
			}
		}

		out, err := s.Client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
			RequestItems: map[string]types.KeysAndAttributes{s.Table: {
				Keys:                     pending,
				ConsistentRead:           aws.Bool(consistent),
				ProjectionExpression:     aws.String(NameProject),
				ExpressionAttributeNames: Names(),
			}},
		})
		if err != nil {
			return Reduced(err)
		}

		if out == nil {
			return fmt.Errorf("%w", store.ErrUnexpectedReply)
		}

		for _, held := range out.Responses[s.Table] {
			each(held)
		}

		pending = out.UnprocessedKeys[s.Table].Keys
		if len(pending) == 0 {
			return nil
		}
	}

	return fmt.Errorf("%w", ErrUnprocessed)
}

func (s Reader) wait(ctx context.Context, d time.Duration) error {
	if s.Wait != nil {
		return s.Wait(ctx, d)
	}

	return Pause(ctx, d)
}

// Pause waits d or until the context ends, whichever is first.
func Pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w", ctx.Err())
	}
}

// ChunksOf splits the keys into the chunks of one call.
func ChunksOf(keys []Item) func(yield func([]Item) bool) {
	return func(yield func([]Item) bool) {
		for start := 0; start < len(keys); start += keyChunk {
			if !yield(keys[start:min(start+keyChunk, len(keys))]) {
				return
			}
		}
	}
}

// RunAll runs the tasks, at most [MaxParallel] at once, and returns the first error (the others are cancelled). Every
// goroutine is over when it returns, on every path; a task that panics is an error of the read, never a crash. One
// task runs in the calling goroutine.
func RunAll(ctx context.Context, tasks []func(context.Context) error) error {
	if len(tasks) == 1 {
		err := wrapContext(ctx)
		if err != nil {
			return err
		}

		err = Guarded(func() error { return tasks[0](ctx) })
		if err != nil {
			return err
		}

		return wrapContext(ctx)
	}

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

	slots := make(chan struct{}, MaxParallel)

launch:
	for _, task := range tasks {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break launch
		}

		wg.Go(func() {
			defer func() { <-slots }()

			err := Guarded(func() error { return task(ctx) })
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

// Guarded runs the call and turns a panic in it (in the client) into [errPanic], with no word of the panic value.
func Guarded(call func() error) (err error) {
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
