package dynamodbstore

import (
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// The names of the expression placeholders, and the expressions that the reads send.
const (
	nameCondExp  = "#exp"
	nameProject  = "#pk, #sk, #n, #c, #at, #exp, #gpk, #gsk, #pass, #final, #confirmed, #parts, #gen"
	nameCounts   = "#c"
	filterLive   = "attribute_not_exists(#exp) OR #exp > :now"
	valNow       = ":now"
	keyCondition = "#gpk = :p AND #gsk < :end"
	partitionEq  = "#pk = :p"
	valP         = ":p"
	valEnd       = ":end"
)

// names are the placeholders of the attribute names that the expressions use.
func names() map[string]string {
	return map[string]string{
		"#pk":        dynamoschema.AttrPK,
		"#sk":        dynamoschema.AttrSK,
		"#n":         dynamoschema.AttrN,
		nameCounts:   dynamoschema.AttrCounts,
		"#at":        dynamoschema.AttrAt,
		nameCondExp:  dynamoschema.AttrExp,
		"#gpk":       dynamoschema.AttrGPK,
		"#gsk":       dynamoschema.AttrGSK,
		"#pass":      dynamoschema.AttrPass,
		"#final":     dynamoschema.AttrFinal,
		"#confirmed": dynamoschema.AttrConfirmed,
		"#parts":     dynamoschema.AttrParts,
		"#gen":       dynamoschema.AttrGen,
	}
}

func strAttr(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func numAttr(value int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(value, 10)}
}

// text is the string attribute of the item.
func text(item map[string]types.AttributeValue, name string) (string, bool) {
	got, ok := item[name].(*types.AttributeValueMemberS)
	if !ok || got == nil {
		return "", false
	}

	return got.Value, true
}

// number is the attribute of the item that holds a whole number of 64 bits.
func number(item map[string]types.AttributeValue, name string) (int64, bool) {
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

// live reports that the item has not expired: no "exp" never expires; an "exp" that is not a number is not an item of
// the exporter, so it is not live either.
func live(item map[string]types.AttributeValue, now int64) bool {
	if _, held := item[dynamoschema.AttrExp]; !held {
		return true
	}

	expires, ok := number(item, dynamoschema.AttrExp)

	return ok && expires > now
}

// bucketItem is a counter of the exporter.
type bucketItem struct {
	flag string
	n    int64
}

// readBucket reads an item of a counter of the shared layout of earlier versions at the partition: a flag that was
// storable then, a count that is a whole number
// that is not negative, a live expiry.
func readBucket(item map[string]types.AttributeValue, partition string, now int64) (bucketItem, bool) {
	key, okPK := text(item, dynamoschema.AttrPK)
	flag, okSK := text(item, dynamoschema.AttrSK)
	count, okN := number(item, dynamoschema.AttrN)

	if !okPK || !okSK || !okN || key != partition || count < 0 || !dynamoschema.HoldableFlag(flag) ||
		!live(item, now) {
		return bucketItem{}, false
	}

	return bucketItem{flag: flag, n: count}, true
}

// readPacked reads an item of a packed counter at the partition: the total of each flag of its map, for an item whose
// key is the partition and whose expiry is live. An entry that is not a whole number that is not negative, or whose
// flag cannot be stored, is skipped (the exporter did not write it); so is an item with no map.
func readPacked(item map[string]types.AttributeValue, partition string, now int64) map[string]int64 {
	key, okPK := text(item, dynamoschema.AttrPK)
	totals, okC := item[dynamoschema.AttrCounts].(*types.AttributeValueMemberM)

	if !okPK || !okC || totals == nil || key != partition || !live(item, now) {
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

// lastItem is a last use of the exporter.
type lastItem struct {
	flag string
	at   int64
}

// readLast reads an item of a last use of the flag set: the key, the time and the keys of the index agree.
func readLast(item map[string]types.AttributeValue, flagSet string, now int64) (lastItem, bool) {
	partition := dynamoschema.LastPK(flagSet)
	key, okPK := text(item, dynamoschema.AttrPK)
	flag, okSK := text(item, dynamoschema.AttrSK)
	gpk, okGPK := text(item, dynamoschema.AttrGPK)
	gsk, okGSK := text(item, dynamoschema.AttrGSK)
	usedAt, okAt := number(item, dynamoschema.AttrAt)

	if !okPK || !okSK || !okGPK || !okGSK || !okAt || key != partition || gpk != partition ||
		!dynamoschema.HoldableFlag(flag) || !live(item, now) {
		return lastItem{}, false
	}

	want, ok := dynamoschema.LastGSK(usedAt, flag)
	if !ok || gsk != want {
		return lastItem{}, false
	}

	return lastItem{flag: flag, at: usedAt}, true
}
