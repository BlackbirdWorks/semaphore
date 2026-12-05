package dynamostore

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"log/slog"
	"maps"
	"slices"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	// flagField holds the name of the flag in its item; the other attributes are the definition.
	flagField = "flag"
	// memberOverhead is what a member adds to the document at the least besides its name and value: the two quotes of
	// the name and the colon. The count never goes over the size of the document, so a read stops early only for a
	// file that is over the limit.
	memberOverhead = 3
	// maxDepth bounds the nesting of lists and maps (DynamoDB itself allows 32 levels).
	maxDepth = 64
)

// builder collects the items of one table. The flag set file is the JSON object of the names and the definitions,
// with the names in order, so that the same items give the same bytes whatever the order they were read in (the
// SHA-256 of the file is its ETag).
type builder struct {
	flags map[string]jsontext.Value
	limit int64
	total int64
	// scanned is the size of the items that are not in the file (left out, or the definition that lost against another
	// item of the same name): they count toward the limit, like what was read.
	scanned  int64
	notFlag  int
	replaced int
}

func newBuilder(limit int64) *builder {
	return &builder{flags: map[string]jsontext.Value{}, limit: limit}
}

// add takes one item: the attribute flag names the flag and is removed, the other attributes are the definition. An
// item without a string flag attribute, or with an attribute that JSON cannot hold (see [encode]), is left out and
// counted. A name that is read again keeps the definition that is greater as bytes, so that the answer does not depend
// on the order of the scan. It fails with [objectstore.ErrTooLarge] as soon as the file would be over the limit.
func (b *builder) add(item map[string]types.AttributeValue) error {
	name, definition, ok := flagOf(item)
	if !ok {
		b.notFlag++
		b.scanned += itemSize(item)

		if b.total+b.scanned > b.limit {
			return objectstore.ErrTooLarge
		}

		return nil
	}

	if old, again := b.flags[name]; again {
		b.total -= int64(len(name)+len(old)) + memberOverhead
		b.replaced++

		loser := old
		if bytes.Compare(old, definition) > 0 {
			definition, loser = old, definition
		}

		b.scanned += int64(len(name)+len(loser)) + memberOverhead
	}

	b.flags[name] = definition
	b.total += int64(len(name)+len(definition)) + memberOverhead

	if b.total+b.scanned > b.limit {
		return objectstore.ErrTooLarge
	}

	return nil
}

// flagOf is the name and the JSON definition of the flag of an item, and false for an item that is no flag.
func flagOf(item map[string]types.AttributeValue) (string, jsontext.Value, bool) {
	name, isString := item[flagField].(*types.AttributeValueMemberS)
	if !isString {
		return "", nil, false
	}

	rest := make(map[string]types.AttributeValue, len(item))
	maps.Copy(rest, item)
	delete(rest, flagField)

	definition, ok := encode(&types.AttributeValueMemberM{Value: rest}, 0)
	if !ok {
		return "", nil, false
	}

	return name.Value, definition, true
}

// encode is the JSON of an attribute value, and false for a value that JSON cannot hold.
//
//   - S is a string, N is a number with the literal DynamoDB sent (never parsed as a float), BOOL and NULL are
//     themselves, L is an array and M is an object with its names in order.
//   - SS and NS (sets) are arrays, sorted, because a set has no order.
//   - B and BS (binary) are refused: JSON has no bytes, and any encoding of them would be a choice the flag format
//     does not know.
func encode(value types.AttributeValue, depth int) (jsontext.Value, bool) {
	var buf bytes.Buffer

	out := &writer{enc: jsontext.NewEncoder(&buf)}
	out.value(value, depth)

	return jsontext.Value(bytes.TrimRight(buf.Bytes(), "\n")), out.ok
}

// writer writes JSON and remembers that a value was refused: after the first refusal it writes nothing.
type writer struct {
	enc    *jsontext.Encoder
	failed bool
	ok     bool
}

func (w *writer) token(tok jsontext.Token) {
	if !w.failed && w.enc.WriteToken(tok) != nil {
		w.failed = true
	}
}

func (w *writer) raw(val jsontext.Value) {
	if !w.failed && w.enc.WriteValue(val) != nil {
		w.failed = true
	}
}

func (w *writer) value(value types.AttributeValue, depth int) {
	w.write(value, depth)

	w.ok = !w.failed
}

func (w *writer) write(value types.AttributeValue, depth int) {
	if depth > maxDepth {
		w.failed = true

		return
	}

	switch val := value.(type) {
	case *types.AttributeValueMemberS:
		w.token(jsontext.String(val.Value))
	case *types.AttributeValueMemberN:
		w.raw(jsontext.Value(val.Value))
	case *types.AttributeValueMemberBOOL:
		w.token(jsontext.Bool(val.Value))
	case *types.AttributeValueMemberNULL:
		w.token(jsontext.Null)
	case *types.AttributeValueMemberSS:
		w.stringSet(val.Value)
	case *types.AttributeValueMemberNS:
		w.numberSet(val.Value)
	case *types.AttributeValueMemberL:
		w.list(val.Value, depth)
	case *types.AttributeValueMemberM:
		w.object(val.Value, depth)
	default:
		// B, BS and a type that a later version of the service adds
		w.failed = true
	}
}

func (w *writer) stringSet(items []string) {
	w.token(jsontext.BeginArray)

	for _, item := range slices.Sorted(slices.Values(items)) {
		w.token(jsontext.String(item))
	}

	w.token(jsontext.EndArray)
}

func (w *writer) numberSet(items []string) {
	w.token(jsontext.BeginArray)

	for _, item := range slices.Sorted(slices.Values(items)) {
		w.raw(jsontext.Value(item))
	}

	w.token(jsontext.EndArray)
}

func (w *writer) list(items []types.AttributeValue, depth int) {
	w.token(jsontext.BeginArray)

	for _, item := range items {
		w.write(item, depth+1)
	}

	w.token(jsontext.EndArray)
}

func (w *writer) object(members map[string]types.AttributeValue, depth int) {
	w.token(jsontext.BeginObject)

	for _, name := range slices.Sorted(maps.Keys(members)) {
		w.token(jsontext.String(name))
		w.write(members[name], depth+1)
	}

	w.token(jsontext.EndObject)
}

// finish writes the flag set file.
func (b *builder) finish() ([]byte, error) {
	var buf bytes.Buffer

	out := &writer{enc: jsontext.NewEncoder(&buf)}

	out.token(jsontext.BeginObject)

	for _, name := range slices.Sorted(maps.Keys(b.flags)) {
		out.token(jsontext.String(name))
		out.raw(b.flags[name])
	}

	out.token(jsontext.EndObject)

	if out.failed {
		return nil, &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
	}

	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// report logs what the file leaves out of the table, once when it appears or when a count changes (the poll of an
// unchanged table logs nothing). It names the connection and the table, and counts; nothing of an item.
func (b *builder) report(ctx context.Context, seen *storekit.LeftOut, connection, table string) {
	logger := logctx.From(ctx)

	switch seen.Observe(table, b.notFlag, b.replaced) {
	case storekit.LeftOutSame:
		return
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, "dynamodb table: no items are left out any more",
			slog.String("connection", connection), slog.String("table", table))

		return
	case storekit.LeftOutChanged:
	}

	if b.notFlag > 0 {
		logger.LogAttrs(ctx, slog.LevelError,
			"dynamodb table: items without a string flag attribute, or that JSON cannot hold, are left out",
			slog.String("connection", connection), slog.String("table", table), slog.Int("items", b.notFlag))
	}

	if b.replaced > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"dynamodb table: a flag name is used by several items, the greatest definition is used",
			slog.String("connection", connection), slog.String("table", table), slog.Int("replaced", b.replaced))
	}
}

// itemSize is the size of an item as the sum of its names and values: the bytes the relay read for it.
func itemSize(item map[string]types.AttributeValue) int64 {
	var size int64

	for name, value := range item {
		size += int64(len(name)) + valueSize(value)
	}

	return size
}

func valueSize(value types.AttributeValue) int64 {
	switch val := value.(type) {
	case *types.AttributeValueMemberS:
		return int64(len(val.Value))
	case *types.AttributeValueMemberN:
		return int64(len(val.Value))
	case *types.AttributeValueMemberB:
		return int64(len(val.Value))
	case *types.AttributeValueMemberSS:
		return sizeOfAll(val.Value)
	case *types.AttributeValueMemberNS:
		return sizeOfAll(val.Value)
	case *types.AttributeValueMemberBS:
		var size int64
		for _, one := range val.Value {
			size += int64(len(one))
		}

		return size
	case *types.AttributeValueMemberL:
		var size int64
		for _, one := range val.Value {
			size += valueSize(one)
		}

		return size
	case *types.AttributeValueMemberM:
		return itemSize(val.Value)
	}

	return 1 // BOOL, NULL
}

func sizeOfAll(items []string) int64 {
	var size int64
	for _, one := range items {
		size += int64(len(one))
	}

	return size
}
