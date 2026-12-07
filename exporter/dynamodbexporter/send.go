package dynamodbexporter

import (
	"context"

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
	// stateMissing is the answer that the table does not exist.
	stateMissing
)

// outcome is the settled answer to one item; class is the reduced error of a retry, code the error code of a refusal.
type outcome struct {
	class error
	code  string
	state state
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

		out = settle(item, err)
	})
	if panicErr != nil {
		return outcome{state: stateRetry, class: errPanic}
	}

	return out
}

// settle sorts the error of one call.
func settle(item item, err error) outcome {
	if err == nil {
		return outcome{state: stateDone}
	}

	class := dynamoschema.Reduce(err)

	code, replied := dynamoschema.ErrorCode(err)
	if !replied {
		return outcome{state: stateRetry, class: class}
	}

	switch {
	case code == codeConditionFailed && item.last:
		return outcome{state: stateDone}
	case code == codeNoTable:
		return outcome{state: stateMissing, class: class}
	case code == codeValidation, code == codeCollectionFull:
		return outcome{state: stateRefused, code: code, class: class}
	}

	return outcome{state: stateRetry, class: class}
}
