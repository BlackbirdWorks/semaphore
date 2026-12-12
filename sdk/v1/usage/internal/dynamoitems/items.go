// Package dynamoitems is what the DynamoDB usage reader and the roll-up share: the layout of the items of the usage
// table (key builders, the expressions that the reads send, the parsing of an item that skips what the exporter could
// not have written), the calls that every read makes (a Query with its pages, a BatchGetItem with the repeats of its
// unprocessed keys, bounded parallel runs) and the shard aggregates a read collects. It is internal to the usage SDK:
// the adapters are its only users.
package dynamoitems

import (
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// The names of the expression placeholders, and the expressions that the reads send.
const (
	NameCondExp  = "#exp"
	NameProject  = "#pk, #sk, #n, #c, #at, #exp, #gpk, #gsk, #pass, #final, #confirmed, #parts, #gen"
	NameCounts   = "#c"
	FilterLive   = "attribute_not_exists(#exp) OR #exp > :now"
	ValNow       = ":now"
	KeyCondition = "#gpk = :p AND #gsk < :end"
	PartitionEq  = "#pk = :p"
	ValP         = ":p"
	ValEnd       = ":end"
)

// Names are the placeholders of the attribute names that the expressions use.
func Names() map[string]string {
	return map[string]string{
		"#pk":        dynamoschema.AttrPK,
		"#sk":        dynamoschema.AttrSK,
		"#n":         dynamoschema.AttrN,
		NameCounts:   dynamoschema.AttrCounts,
		"#at":        dynamoschema.AttrAt,
		NameCondExp:  dynamoschema.AttrExp,
		"#gpk":       dynamoschema.AttrGPK,
		"#gsk":       dynamoschema.AttrGSK,
		"#pass":      dynamoschema.AttrPass,
		"#final":     dynamoschema.AttrFinal,
		"#confirmed": dynamoschema.AttrConfirmed,
		"#parts":     dynamoschema.AttrParts,
		"#gen":       dynamoschema.AttrGen,
	}
}

// StrAttr is a string attribute.
func StrAttr(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

// NumAttr is a number attribute.
func NumAttr(value int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(value, 10)}
}

// Text is the string attribute of the item.
func Text(item map[string]types.AttributeValue, name string) (string, bool) {
	got, ok := item[name].(*types.AttributeValueMemberS)
	if !ok || got == nil {
		return "", false
	}

	return got.Value, true
}

// Number is the attribute of the item that holds a whole number of 64 bits.
func Number(item map[string]types.AttributeValue, name string) (int64, bool) {
	got, ok := item[name].(*types.AttributeValueMemberN)
	if !ok || got == nil {
		return 0, false
	}

	return wholeNumber(got.Value)
}

// maxNumberText bounds the text of a number that is read: DynamoDB numbers have at most 38 digits and a short
// exponent.
const maxNumberText = 64

// maxShift is the largest power of ten that is applied to read a whole number: an int64 has 19 digits.
const maxShift = 19

// wholeNumber reads the number of DynamoDB (a decimal that may have a fraction and an exponent, such as "42", "1.0" or
// "1E+3") when it is a whole number within int64, exactly: no float is involved.
func wholeNumber(raw string) (int64, bool) {
	value, err := strconv.ParseInt(raw, 10, 64)
	if err == nil {
		return value, true
	}

	if len(raw) > maxNumberText {
		return 0, false
	}

	mantissa, exponent, ok := splitExponent(raw)
	if !ok {
		return 0, false
	}

	sign, mantissa := signOf(mantissa)
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := whole + fraction

	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return 0, false
	}

	digits, ok = scaled(strings.TrimLeft(digits, "0"), exponent-len(fraction))
	if !ok {
		return 0, false
	}

	if digits == "" {
		return 0, true
	}

	value, err = strconv.ParseInt(sign+digits, 10, 64)

	return value, err == nil
}

// splitExponent cuts the exponent ("E+3") off the number: the mantissa and the exponent, 0 for none.
func splitExponent(raw string) (string, int, bool) {
	cut := strings.IndexAny(raw, "eE")
	if cut < 0 {
		return raw, 0, true
	}

	exponent, err := strconv.Atoi(raw[cut+1:])
	if err != nil || exponent < -maxNumberText || exponent > maxNumberText {
		return "", 0, false
	}

	return raw[:cut], exponent, true
}

// scaled is the digits times ten to the shift as the digits of a whole number: false when it is not whole or too long.
func scaled(digits string, shift int) (string, bool) {
	switch {
	case digits == "":
		return "", true
	case shift >= 0 && shift <= maxShift:
		return digits + strings.Repeat("0", shift), true
	case shift < 0 && -shift <= len(digits) && strings.Trim(digits[len(digits)+shift:], "0") == "":
		return digits[:len(digits)+shift], true
	}

	return "", false
}

func signOf(text string) (string, string) {
	switch {
	case strings.HasPrefix(text, "-"):
		return "-", text[1:]
	case strings.HasPrefix(text, "+"):
		return "", text[1:]
	}

	return "", text
}

// Live reports that the item has not expired: no "exp" never expires; an "exp" that is not a number is not an item of
// the exporter, so it is not live either.
func Live(item map[string]types.AttributeValue, now int64) bool {
	if _, held := item[dynamoschema.AttrExp]; !held {
		return true
	}

	expires, ok := Number(item, dynamoschema.AttrExp)

	return ok && expires > now
}

// BucketItem is a counter of the exporter.
type BucketItem struct {
	Flag string
	N    int64
}

// ReadBucket reads an item of a counter of the shared layout of earlier versions at the partition: a flag that was
// storable then, a count that is a whole number
// that is not negative, a live expiry.
func ReadBucket(item map[string]types.AttributeValue, partition string, now int64) (BucketItem, bool) {
	key, okPK := Text(item, dynamoschema.AttrPK)
	flag, okSK := Text(item, dynamoschema.AttrSK)
	count, okN := Number(item, dynamoschema.AttrN)

	if !okPK || !okSK || !okN || key != partition || count < 0 || !dynamoschema.HoldableFlag(flag) ||
		!Live(item, now) {
		return BucketItem{}, false
	}

	return BucketItem{Flag: flag, N: count}, true
}

// ReadPacked reads an item of a packed counter at the partition: the total of each flag of its map, for an item whose
// key is the partition and whose expiry is live. An entry that is not a whole number that is not negative, or whose
// flag cannot be stored, is skipped (the exporter did not write it); so is an item with no map.
func ReadPacked(item map[string]types.AttributeValue, partition string, now int64) map[string]int64 {
	key, okPK := Text(item, dynamoschema.AttrPK)
	totals, okC := item[dynamoschema.AttrCounts].(*types.AttributeValueMemberM)

	if !okPK || !okC || totals == nil || key != partition || !Live(item, now) {
		return nil
	}

	out := make(map[string]int64, len(totals.Value))

	for flag, raw := range totals.Value {
		held, ok := raw.(*types.AttributeValueMemberN)
		if !ok || held == nil || !dynamoschema.HoldableFlag(flag) {
			continue
		}

		count, whole := wholeNumber(held.Value)
		if !whole || count < 0 {
			continue
		}

		out[flag] = count
	}

	return out
}

// LastItem is a last use of the exporter.
type LastItem struct {
	Flag string
	At   int64
}

// ReadLast reads an item of a last use of the flag set: the key, the time and the keys of the index agree.
func ReadLast(item map[string]types.AttributeValue, flagSet string, now int64) (LastItem, bool) {
	partition := dynamoschema.LastPK(flagSet)
	key, okPK := Text(item, dynamoschema.AttrPK)
	flag, okSK := Text(item, dynamoschema.AttrSK)
	gpk, okGPK := Text(item, dynamoschema.AttrGPK)
	gsk, okGSK := Text(item, dynamoschema.AttrGSK)
	usedAt, okAt := Number(item, dynamoschema.AttrAt)

	if !okPK || !okSK || !okGPK || !okGSK || !okAt || key != partition || gpk != partition ||
		!dynamoschema.HoldableFlag(flag) || !Live(item, now) {
		return LastItem{}, false
	}

	want, ok := dynamoschema.LastGSK(usedAt, flag)
	if !ok || gsk != want {
		return LastItem{}, false
	}

	return LastItem{Flag: flag, At: usedAt}, true
}
