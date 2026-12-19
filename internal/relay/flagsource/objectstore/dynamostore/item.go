package dynamostore

import (
	"bytes"
	"encoding/json/jsontext"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// itemState says what became of an item of the table.
type itemState int

const (
	// itemKept is a flag or a tombstone, as the delta set takes it.
	itemKept itemState = iota
	// itemBroken is an item whose key is a flag but whose definition JSON cannot hold. It goes to the delta set as an
	// unreadable item: the definition the set holds for the flag stays served (a typo of a writer does not remove a
	// flag), and none is invented when none is held.
	itemBroken
	// itemNoKey is an item whose partition or sort key is not that of a flag of the table: nothing says which flag it
	// is, so nothing is invented and it is counted and left out.
	itemNoKey
)

// itemOf maps an item of the table, or of a BatchGetItem, to the item of the delta set.
//
//   - The flag key is the tail of the sort key (the attribute flag is a copy and is not read).
//   - upd is the update time and rev the revision. A missing or unreadable upd is 0: the delta set serves the item and
//     plans a full read at every pass while it holds one (see [deltaset.Item]); a missing or unreadable rev is 0.
//   - del=true is a tombstone.
//   - The definition is the map def, in the JSON the old layout gave (see [encode]).
func itemOf(attrs map[string]types.AttributeValue) (deltaset.Item, itemState) {
	key, err := dynamokey.ParseKey(stringOf(attrs[dynamokey.AttrPK]), stringOf(attrs[dynamokey.AttrSK]))
	if err != nil {
		return deltaset.Item{}, itemNoKey
	}

	item := deltaset.Item{
		Key:     key.Flag(),
		Updated: updateOf(attrs[dynamokey.AttrUpd]),
		Rev:     revOf(attrs[dynamokey.AttrRev]),
	}

	if flag, isBool := attrs[dynamokey.AttrDel].(*types.AttributeValueMemberBOOL); isBool && flag.Value {
		item.Deleted = true

		return item, itemKept
	}

	definition, isMap := attrs[dynamokey.AttrDef].(*types.AttributeValueMemberM)
	if isMap {
		if json, ok := encode(definition, 0); ok {
			item.Definition = json

			return item, itemKept
		}
	}

	return deltaset.Item{Key: item.Key, Updated: item.Updated, Unreadable: true}, itemBroken
}

func stringOf(value types.AttributeValue) string {
	text, _ := value.(*types.AttributeValueMemberS)
	if text == nil {
		return ""
	}

	return text.Value
}

func numberOf(value types.AttributeValue) (string, bool) {
	num, isNumber := value.(*types.AttributeValueMemberN)
	if !isNumber {
		return "", false
	}

	return num.Value, true
}

func updateOf(value types.AttributeValue) int64 {
	text, ok := numberOf(value)
	if !ok {
		return 0
	}

	at, err := dynamokey.ParseUpdate(text)
	if err != nil {
		return 0
	}

	return at.UnixMilli()
}

func revOf(value types.AttributeValue) int64 {
	text, ok := numberOf(value)
	if !ok {
		return 0
	}

	rev, err := dynamokey.ParseRev(text)
	if err != nil {
		return 0
	}

	return rev
}

// assemble is the flag file of the live items of a set, in order of their keys (what [deltaset.Set.Live] returns): the
// bytes are the same for the same items, so the SHA-256 of them is the ETag.
func assemble(live []deltaset.Item) ([]byte, error) {
	var buf bytes.Buffer

	out := &writer{enc: jsontext.NewEncoder(&buf, jsonkit.Wire())}

	out.token(jsontext.BeginObject)

	for _, item := range live {
		out.token(jsontext.String(item.Key))
		out.raw(item.Definition)
	}

	out.token(jsontext.EndObject)

	if out.failed {
		return nil, &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}
