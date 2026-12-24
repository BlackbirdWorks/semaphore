package dynamodbstore

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	codeConditional = "ConditionalCheckFailed"
	codeValidation  = "ValidationException"
	codeCancelValid = "ValidationError"
	numberBase      = 10
	numberBits      = 64
)

// metaSuffix ends the metadata key of a segment (redisproto.MetaKey).
const metaSuffix = "}:meta"

// sizePhrases is UNCONFIRMED. It lists the texts of the ValidationException that DynamoDB answers for an item over its
// limit. The API reference does not print them (its common-error and UpdateItem pages only name the exception); they
// are the wording of the service as known from its answers, one per request kind, and a match is made on the exception
// type AND one of these phrases, never on the phrase alone. They are NOT confirmed against the documentation, the
// emulator or the service: the rows use these texts as given, and a service that words it differently gives a plain
// error, which the writer reports as a partial or failed call.
//   - "Item size has exceeded the maximum allowed size": PutItem, BatchWriteItem and the items of a transaction.
//   - "Item size to update has exceeded the maximum allowed size": UpdateItem (the case of ADD ids).
func sizePhrases() []string {
	return []string{
		"Item size has exceeded the maximum allowed size",
		"Item size to update has exceeded the maximum allowed size",
	}
}

func sizeMessage(message string) bool {
	return slices.ContainsFunc(sizePhrases(), func(phrase string) bool { return strings.Contains(message, phrase) })
}

// nameOfMetaKey reads the segment name from a metadata key: the text between the last "{" and the "}:meta" that ends
// it.
func nameOfMetaKey(key string) (string, error) {
	rest, ok := strings.CutSuffix(key, metaSuffix)
	if !ok {
		return "", ErrBadMetaName
	}

	_, name, found := strings.CutLast(rest, "{")
	if !found {
		return "", ErrBadMetaName
	}

	if dynamoproto.CheckName(name) != nil {
		return "", ErrBadMetaName
	}

	return name, nil
}

func str(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func num(value int64) *types.AttributeValueMemberN {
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
		default:
			if name == dynamoproto.AttrFormat {
				out.FormatBadType = true
			}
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

// decodeMeta reads a metadata item. An unsupported format matches [store.ErrUnsupportedFormat], and a malformed item
// matches [store.ErrBadMeta], both of which the writer knows.
func decodeMeta(item map[string]types.AttributeValue) (dynamoproto.Meta, error) {
	meta, err := dynamoproto.DecodeMeta(raw(item))
	if err != nil {
		if errors.Is(err, dynamoproto.ErrUnsupportedFormat) {
			return meta, fmt.Errorf("%w: %w", store.ErrUnsupportedFormat, err)
		}

		return meta, fmt.Errorf("%w: %w", store.ErrBadMeta, err)
	}

	return meta, nil
}

// failedCondition tells whether err is a failed condition of a single request.
func failedCondition(err error) bool {
	_, ok := errors.AsType[*types.ConditionalCheckFailedException](err)

	return ok
}

// canceledCondition tells whether err is a cancelled transaction whose first item, the guard of the lock, failed its
// condition.
func canceledCondition(err error) bool {
	canceled, ok := errors.AsType[*types.TransactionCanceledException](err)
	if !ok || len(canceled.CancellationReasons) == 0 {
		return false
	}

	return aws.ToString(canceled.CancellationReasons[0].Code) == codeConditional
}

// isValidation tells whether err is a ValidationException.
func isValidation(err error) bool {
	api, ok := errors.AsType[smithy.APIError](err)

	return ok && api.ErrorCode() == codeValidation
}

// mapSize maps the answer of DynamoDB for an item over its limit to [dynamoproto.ErrSetTooLarge].
func mapSize(err error) error {
	api, isAPI := errors.AsType[smithy.APIError](err)
	if isAPI && api.ErrorCode() == codeValidation && sizeMessage(api.ErrorMessage()) {
		return fmt.Errorf("%w: %w", dynamoproto.ErrSetTooLarge, err)
	}

	// a transaction reports a validation failure of one of its items as a cancellation reason
	if canceled, ok := errors.AsType[*types.TransactionCanceledException](err); ok {
		for _, reason := range canceled.CancellationReasons {
			if aws.ToString(reason.Code) == codeCancelValid && sizeMessage(aws.ToString(reason.Message)) {
				return fmt.Errorf("%w: %w", dynamoproto.ErrSetTooLarge, err)
			}
		}
	}

	return err
}
