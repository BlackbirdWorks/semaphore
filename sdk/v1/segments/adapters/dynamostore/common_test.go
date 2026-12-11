package dynamostore_test

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// immediate is the pause of a test: none.
func immediate(context.Context, time.Duration) error { return nil }

// text is the text of a string or number attribute.
func text(value types.AttributeValue) string {
	switch typed := value.(type) {
	case *types.AttributeValueMemberS:
		return typed.Value
	case *types.AttributeValueMemberN:
		return typed.Value
	}

	return ""
}
