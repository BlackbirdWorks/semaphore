package dynamodbexporter

import (
	"context"
	"errors"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
)

// state is what the exporter makes of the answer to one item.
type state int

const (
	// stateRetry is a failure that may pass: throttling, a network error, a deadline, an answer that is not known to be
	// final. The zero value, so that an item with no answer is sent again.
	stateRetry state = iota
	// stateDone is an item that was applied, or whose condition failed (a last use that is older than the stored one).
	stateDone
	// stateRefused is an item that DynamoDB refuses for good: no repeat changes the answer. An answer that may be a fault
	// of the configuration (AccessDeniedException, UnrecognizedClientException) is NOT one: it normally hits every item,
	// so it fails the flush (stateRetry).
	stateRefused
	// stateConflict is the answer that the condition of a write failed. For a last use it is a success (a newer one is
	// stored); for a counter it may carry the stored total, which the exporter writes on top of.
	stateConflict
	// stateMissing is the answer that the table does not exist.
	stateMissing
)

// outcome is the settled answer to one item; class is the reduced error of a retry, code the error code of a refusal.
type outcome struct {
	class error
	code  string
	state state
	// stored is the total that the refusal of a counter write returned, valid when hasStored is set.
	stored    int64
	hasStored bool
}

// send is one UpdateItem call. A panic of the client is that item's failure and nothing else: [panicguard] logs its
// type and stack, never its value (it may quote a key), and the item gets [errPanic].
func send(ctx context.Context, client Client, item item) outcome {
	var out outcome

	panicErr := panicguard.Call(ctx, "dynamodbexporter write", func() {
		err := ctx.Err()
		if err == nil {
			_, err = client.UpdateItem(ctx, item.input)
		}

		out = settle(err)
	})
	if panicErr != nil {
		return outcome{state: stateRetry, class: errPanic}
	}

	return out
}

// settle sorts the error of one call.
func settle(err error) outcome {
	if err == nil {
		return outcome{state: stateDone}
	}

	class := dynamoschema.Reduce(err)

	code, replied := dynamoschema.ErrorCode(err)
	if !replied {
		return outcome{state: stateRetry, class: class}
	}

	switch {
	case code == codeConditionFailed:
		stored, has := storedTotal(err)

		return outcome{state: stateConflict, stored: stored, hasStored: has}
	case code == codeNoTable:
		return outcome{state: stateMissing, class: class}
	case code == codeValidation, code == codeCollectionFull:
		return outcome{state: stateRefused, code: code, class: class}
	}

	return outcome{state: stateRetry, class: class}
}

// storedTotal is the total that the refusal of a counter write carries (the item as it was), if it does.
func storedTotal(err error) (int64, bool) {
	var refused *types.ConditionalCheckFailedException
	if !errors.As(err, &refused) {
		return 0, false
	}

	held, ok := refused.Item[dynamoschema.AttrN].(*types.AttributeValueMemberN)
	if !ok {
		return 0, false
	}

	total, parseErr := strconv.ParseInt(held.Value, 10, 64)

	return total, parseErr == nil
}
