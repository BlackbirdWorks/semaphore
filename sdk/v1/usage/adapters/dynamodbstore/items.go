package dynamodbstore

import (
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
)

// The names of the expression placeholders, and the expressions that the reads send.
const (
	nameCondExp  = "#exp"
	nameProject  = "#pk, #sk, #n, #at, #exp, #gpk, #gsk"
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
		"#pk": dynamoschema.AttrPK, "#sk": dynamoschema.AttrSK, "#n": dynamoschema.AttrN, "#at": dynamoschema.AttrAt,
		nameCondExp: dynamoschema.AttrExp, "#gpk": dynamoschema.AttrGPK, "#gsk": dynamoschema.AttrGSK,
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

// maxNumberText bounds the text of a number that is read: DynamoDB numbers have at most 38 digits and a short exponent.
const maxNumberText = 64

// maxShift is the largest power of ten that is applied to read a whole number: an int64 has 19 digits.
const maxShift = 19

// wholeNumber reads the number of DynamoDB (a decimal that may have a fraction and an exponent, such as "42", "1.0" or
// "1E+3") when it is a whole number within int64, exactly: no float is involved.
func wholeNumber(raw string) (int64, bool) {
	if value, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return value, true
	}

	if len(raw) > maxNumberText {
		return 0, false
	}

	mantissa, exponent := raw, 0

	if cut := strings.IndexAny(raw, "eE"); cut >= 0 {
		parsed, err := strconv.Atoi(raw[cut+1:])
		if err != nil || parsed < -maxNumberText || parsed > maxNumberText {
			return 0, false
		}

		mantissa, exponent = raw[:cut], parsed
	}

	sign, mantissa := signOf(mantissa)
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := whole + fraction
	shift := exponent - len(fraction)

	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return 0, false
	}

	digits = strings.TrimLeft(digits, "0")

	switch {
	case digits == "":
		return 0, true
	case shift >= 0 && shift <= maxShift:
		digits += strings.Repeat("0", shift)
	case shift < 0 && -shift <= len(digits) && strings.Trim(digits[len(digits)+shift:], "0") == "":
		digits = digits[:len(digits)+shift]
	default:
		return 0, false
	}

	value, err := strconv.ParseInt(sign+digits, 10, 64)

	return value, err == nil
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

// readBucket reads an item of a counter at the partition: a flag that is storable, a count that is a whole number
// that is not negative, a live expiry.
func readBucket(item map[string]types.AttributeValue, partition string, now int64) (bucketItem, bool) {
	pk, okPK := text(item, dynamoschema.AttrPK)
	flag, okSK := text(item, dynamoschema.AttrSK)
	n, okN := number(item, dynamoschema.AttrN)

	if !okPK || !okSK || !okN || pk != partition || n < 0 || !dynamoschema.HoldableFlag(flag) || !live(item, now) {
		return bucketItem{}, false
	}

	return bucketItem{flag: flag, n: n}, true
}

// lastItem is a last use of the exporter.
type lastItem struct {
	flag string
	at   int64
}

// readLast reads an item of a last use of the flag set: the key, the time and the keys of the index agree.
func readLast(item map[string]types.AttributeValue, flagSet string, now int64) (lastItem, bool) {
	partition := dynamoschema.LastPK(flagSet)
	pk, okPK := text(item, dynamoschema.AttrPK)
	flag, okSK := text(item, dynamoschema.AttrSK)
	gpk, okGPK := text(item, dynamoschema.AttrGPK)
	gsk, okGSK := text(item, dynamoschema.AttrGSK)
	at, okAt := number(item, dynamoschema.AttrAt)

	if !okPK || !okSK || !okGPK || !okGSK || !okAt || pk != partition || gpk != partition ||
		!dynamoschema.HoldableFlag(flag) || !live(item, now) {
		return lastItem{}, false
	}

	want, ok := dynamoschema.LastGSK(at, flag)
	if !ok || gsk != want {
		return lastItem{}, false
	}

	return lastItem{flag: flag, at: at}, true
}
