package dynamostore

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	codeConditional = "ConditionalCheckFailed"
	codeValidation  = "ValidationException"
	sizeExceeded    = "Item size has exceeded the maximum allowed size"
	numberBase      = 10
	numberBits      = 64
)

// metaSuffix ends the metadata key of a segment (redisproto.MetaKey).
const metaSuffix = "}:meta"

// nameOfMetaKey reads the segment name from a metadata key: the text between the last "{" and the "}:meta" that ends it.
func nameOfMetaKey(key string) (string, error) {
	rest, ok := strings.CutSuffix(key, metaSuffix)
	if !ok {
		return "", ErrBadMetaName
	}

	open := strings.LastIndexByte(rest, '{')
	if open < 0 {
		return "", ErrBadMetaName
	}

	name := rest[open+1:]
	if dynamoproto.CheckName(name) != nil {
		return "", ErrBadMetaName
	}

	return name, nil
}

func str(value string) types.AttributeValue { return &types.AttributeValueMemberS{Value: value} }

func num(value int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(value, numberBase)}
}

func keyOf(partition, sortKey string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{dynamoproto.AttrPK: str(partition), dynamoproto.AttrSK: str(sortKey)}
}

func metaKeyOf(name string) map[string]types.AttributeValue {
	return keyOf(dynamoproto.MetaPK(name), dynamoproto.SKMeta)
}

func setKeyOf(name string) map[string]types.AttributeValue {
	return keyOf(dynamoproto.MetaPK(name), dynamoproto.SKSet)
}

// refName checks the name of the segment of a reference.
func refName(ref *store.Ref) (string, error) {
	err := dynamoproto.CheckName(ref.Name)
	if err != nil {
		return "", fmt.Errorf("segment %q: %w", ref.Name, err)
	}

	return ref.Name, nil
}

// raw splits the attributes of an item by kind.
func raw(item map[string]types.AttributeValue) dynamoproto.Raw {
	out := dynamoproto.Raw{S: map[string]string{}, N: map[string]string{}}

	for name, value := range item {
		switch typed := value.(type) {
		case *types.AttributeValueMemberS:
			out.S[name] = typed.Value
		case *types.AttributeValueMemberN:
			out.N[name] = typed.Value
		}
	}

	return out
}

// idsOf reads the String Set of the set item; none for a missing item or attribute.
func idsOf(item map[string]types.AttributeValue) []string {
	set, ok := item[dynamoproto.AttrIDs].(*types.AttributeValueMemberSS)
	if !ok {
		return nil
	}

	return set.Value
}

// decodeMeta reads a metadata item. A malformed one matches [redisproto.ErrBadMeta], which the writer knows.
func decodeMeta(item map[string]types.AttributeValue) (dynamoproto.Meta, error) {
	meta, err := dynamoproto.DecodeMeta(raw(item))
	if err != nil {
		return meta, fmt.Errorf("%w: %w", redisproto.ErrBadMeta, err)
	}

	return meta, nil
}

// failedCondition tells whether err is a failed condition of a single request.
func failedCondition(err error) bool {
	var failed *types.ConditionalCheckFailedException

	return errors.As(err, &failed)
}

// canceledCondition tells whether err is a cancelled transaction whose item at index failed its condition.
func canceledCondition(err error, index int) bool {
	var canceled *types.TransactionCanceledException

	if !errors.As(err, &canceled) || index >= len(canceled.CancellationReasons) {
		return false
	}

	return aws.ToString(canceled.CancellationReasons[index].Code) == codeConditional
}

// isValidation tells whether err is a ValidationException.
func isValidation(err error) bool {
	var api smithy.APIError

	return errors.As(err, &api) && api.ErrorCode() == codeValidation
}

// mapSize maps the answer of DynamoDB for an item over its limit to [dynamoproto.ErrSetTooLarge].
func mapSize(err error) error {
	var api smithy.APIError

	if errors.As(err, &api) && api.ErrorCode() == codeValidation && strings.Contains(api.ErrorMessage(), sizeExceeded) {
		return fmt.Errorf("%w: %w", dynamoproto.ErrSetTooLarge, err)
	}

	return err
}
