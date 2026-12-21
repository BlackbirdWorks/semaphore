package dynamodbexporter_test

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// writerMask hides the random part of a writer key, which differs in each run: what stays is its generation.
var writerMask = regexp.MustCompile(`^[0-9a-f]{24}([0-9a-f]{8})(#\d+)?$`)

var placeholder = regexp.MustCompile(`[#:][A-Za-z0-9_]+`)

// fake is a [dynamodbexporter.Client] that records the calls and answers from a script.
type fake struct {
	// answer gives the error of the call, the attempt being the number of the call of that item, from 1; nil is none.
	answer   func(key string, attempt int) error
	reached  chan struct{}
	attempts map[string]int
	calls    []*dynamodb.UpdateItemInput
	// barrier, when above zero, holds each call until that many are in flight at once (or the context ends).
	barrier  int
	mu       sync.Mutex
	inflight atomic.Int32
	peak     atomic.Int32
	// unbounded is set when a call arrives with a context that has no deadline.
	unbounded atomic.Bool
}

// now is the one instant of the tests.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

func usageEvent(set, flag string, count int64, lastUsed time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     set,
		Key:         flag,
		Count:       count,
		LastUsed:    lastUsed,
		WindowStart: lastUsed.Add(-time.Minute),
		WindowEnd:   lastUsed,
	})
}

// callKey names the item of a call: its partition key and sort key.
func callKey(input *dynamodb.UpdateItemInput) string {
	return attr(input.Key["pk"]) + " | " + writerMask.ReplaceAllString(attr(input.Key["sk"]), "<writer>/$1$2")
}

// hourKey is the call key of the hourly item of the flag's shard in the flag set "a" in the hour of the tests (the
// 15th of June 2099, 12h), and dayKey the one of the day, for the first writer part of a writer: what [callKey] gives
// for it.
func hourKey(flag string) string {
	return "u3#h#2099-06-15T12#a#" + dynamoschema.Shard(flag) + " | <writer>/00000000"
}

func dayKey(flag string) string {
	return "u3#d#2099-06-15#a#" + dynamoschema.Shard(flag) + " | <writer>/00000000"
}

func attr(value types.AttributeValue) string {
	switch got := value.(type) {
	case *types.AttributeValueMemberS:
		return got.Value
	case *types.AttributeValueMemberN:
		return got.Value
	case *types.AttributeValueMemberM:
		parts := make([]string, 0, len(got.Value))
		for _, name := range slices.Sorted(maps.Keys(got.Value)) {
			parts = append(parts, name+"="+attr(got.Value[name]))
		}

		return "{" + strings.Join(parts, " ") + "}"
	}

	return fmt.Sprintf("%T", value)
}

// withBarrier makes a fake that holds each call until n are in flight at once.
func withBarrier(n int) *fake { return &fake{barrier: n, reached: make(chan struct{})} }

func (f *fake) UpdateItem(
	ctx context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	_, deadline := ctx.Deadline()
	if !deadline {
		f.unbounded.Store(true)
	}

	f.inflight.Add(1)
	defer f.inflight.Add(-1)

	err := f.hold(ctx)
	if err != nil {
		return nil, err
	}

	problem := unbound(input)
	if problem != "" {
		return nil, &smithy.GenericAPIError{Code: "ValidationException", Message: problem}
	}

	key, attempt := f.record(input)

	if f.answer == nil {
		return &dynamodb.UpdateItemOutput{}, nil
	}

	err = f.answer(key, attempt)
	if err != nil {
		return nil, err
	}

	return &dynamodb.UpdateItemOutput{}, nil
}

// hold counts the calls in flight at once and, with a barrier, holds the call until enough are.
func (f *fake) hold(ctx context.Context) error {
	now := f.inflight.Load()

	for {
		old := f.peak.Load()
		if now <= old || f.peak.CompareAndSwap(old, now) {
			break
		}
	}

	if f.barrier == 0 {
		return nil
	}

	if int(now) >= f.barrier {
		f.mu.Lock()
		select {
		case <-f.reached:
		default:
			close(f.reached)
		}
		f.mu.Unlock()
	}

	select {
	case <-f.reached:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("operation error: %w", ctx.Err())
	}
}

// record keeps the call and says which attempt of its item it is.
func (f *fake) record(input *dynamodb.UpdateItemInput) (string, int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.attempts == nil {
		f.attempts = map[string]int{}
	}

	key := callKey(input)
	f.attempts[key]++
	f.calls = append(f.calls, input)

	return key, f.attempts[key]
}

// seen is the number of calls so far, and tried the number of calls of an item.
func (f *fake) seen() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.calls)
}

func (f *fake) tried(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.attempts[key]
}

// render writes the calls as text, sorted by item, one block for each.
func (f *fake) render() string {
	f.mu.Lock()
	defer f.mu.Unlock()

	blocks := make([]string, 0, len(f.calls))

	for _, input := range f.calls {
		var out strings.Builder

		fmt.Fprintf(&out, "table %s\nkey %s\nupdate %s\n", *input.TableName, callKey(input), *input.UpdateExpression)

		if input.ConditionExpression != nil {
			fmt.Fprintf(&out, "condition %s\n", *input.ConditionExpression)
		}

		for _, name := range slices.Sorted(maps.Keys(input.ExpressionAttributeNames)) {
			fmt.Fprintf(&out, "name %s = %s\n", name, input.ExpressionAttributeNames[name])
		}

		for _, name := range slices.Sorted(maps.Keys(input.ExpressionAttributeValues)) {
			fmt.Fprintf(&out, "value %s = %s\n", name, attr(input.ExpressionAttributeValues[name]))
		}

		blocks = append(blocks, out.String())
	}

	slices.Sort(blocks)

	return strings.Join(blocks, "\n")
}

// unbound is what the service says to an update whose placeholders and the names and values it defines differ: a
// placeholder with no definition, and a definition that no expression uses, are both refused (ValidationException).
func unbound(input *dynamodb.UpdateItemInput) string {
	used := map[string]bool{}

	for _, expression := range []*string{input.UpdateExpression, input.ConditionExpression} {
		if expression == nil {
			continue
		}

		for _, token := range placeholder.FindAllString(*expression, -1) {
			used[token] = true
		}
	}

	for token := range used {
		_, isName := input.ExpressionAttributeNames[token]
		_, isValue := input.ExpressionAttributeValues[token]

		if !isName && !isValue {
			return "an expression placeholder is not defined: " + token
		}
	}

	for token := range input.ExpressionAttributeNames {
		if !used[token] {
			return "an expression attribute name is not used: " + token
		}
	}

	for token := range input.ExpressionAttributeValues {
		if !used[token] {
			return "an expression attribute value is not used: " + token
		}
	}

	return ""
}

// newExporter makes an exporter on the client that is closed when the test ends, so that its background retry is over.
func newExporter(t *testing.T, client dynamodbexporter.Client) *dynamodbexporter.Exporter {
	t.Helper()

	exp := &dynamodbexporter.Exporter{
		Client: client, Now: now, Table: "usage_table",
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}

	t.Cleanup(func() { testhelpers.LogError(t, exp.Close()) })

	return exp
}
