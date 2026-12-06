package dynamodbexporter

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
)

// The names that the update expressions use (placeholders, so that no attribute name can be a reserved word).
const (
	nameN   = "#n"
	nameAt  = "#at"
	nameExp = "#exp"
	nameGPK = "#gpk"
	nameGSK = "#gsk"

	valN   = ":n"
	valAt  = ":at"
	valExp = ":exp"
	valGPK = ":gpk"
	valGSK = ":gsk"
)

// The expressions. A counter is ADDed to (the one operation that is atomic on the server, so that relays that write
// the same key lose nothing). A last use is set only when it is not older than the stored one, and all of its
// attributes move together, the ones of the index too, in the one conditional update.
const (
	counterUpdate = "SET " + nameExp + " = " + valExp + " ADD " + nameN + " " + valN
	lastSet       = "SET " + nameAt + " = " + valAt + ", " + nameGPK + " = " + valGPK + ", " + nameGSK + " = " + valGSK
	lastUpdate    = lastSet + ", " + nameExp + " = " + valExp
	lastUnbounded = lastSet + " REMOVE " + nameExp
	lastCondition = "attribute_not_exists(" + nameAt + ") OR " + nameAt + " <= " + valAt
)

// item is one UpdateItem call of a flush.
type item struct {
	input *dynamodb.UpdateItemInput
	// last is true for a last use, whose failed condition is no failure.
	last bool
}

func strAttr(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func numAttr(value int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(value, 10)}
}

func key(partition, sort string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{dynamoschema.AttrPK: strAttr(partition), dynamoschema.AttrSK: strAttr(sort)}
}

// itemsOf builds the updates of one flush: the last uses first, then the hourly and the daily buckets, flag sets,
// buckets and flags in bytewise order, so that two flushes of the same keys issue the same calls. A flag set or flag
// that DynamoDB cannot hold (see [dynamoschema.HoldableSet] and [dynamoschema.HoldableFlag]) is left out and counted
// in skipped, once for each flag that has a last use.
func itemsOf(table string, batch usagefold.Batch) ([]item, int) {
	var (
		last, hours, days []item
		skipped           int
	)

	for _, name := range batch.SetNames() {
		set := batch.Sets[name]

		if !dynamoschema.HoldableSet(name) {
			skipped += len(set.FlagKeys())

			continue
		}

		for _, flag := range set.FlagKeys() {
			made, ok := lastItem(table, name, flag, set.Last[flag], set.LastExpireAt)
			if !ok {
				skipped++

				continue
			}

			last = append(last, made)
		}

		hours = appendBuckets(hours, table, name, set.Hours, dynamoschema.HourPK)
		days = appendBuckets(days, table, name, set.Days, dynamoschema.DayPK)
	}

	return append(append(last, hours...), days...), skipped
}

func appendBuckets(
	into []item, table, flagSet string, held []usagefold.Bucket, pkOf func(string, time.Time) string,
) []item {
	for _, bucket := range held {
		partition := pkOf(flagSet, bucket.Start)

		for _, flag := range bucket.FlagKeys() {
			if !dynamoschema.HoldableFlag(flag) {
				continue
			}

			into = append(into, item{input: &dynamodb.UpdateItemInput{
				TableName:                aws.String(table),
				Key:                      key(partition, flag),
				UpdateExpression:         aws.String(counterUpdate),
				ExpressionAttributeNames: map[string]string{nameN: dynamoschema.AttrN, nameExp: dynamoschema.AttrExp},
				ExpressionAttributeValues: map[string]types.AttributeValue{
					valN: numAttr(bucket.Counts[flag]), valExp: numAttr(bucket.ExpireAt.Unix()),
				},
			}})
		}
	}

	return into
}

// lastItem is the conditional update of the last use of a flag; it is false for a flag that cannot be held or a use
// before the epoch. A zero expiry is "never": the update removes the attribute, so that an earlier one does not make
// the item expire.
func lastItem(table, flagSet, flag string, used int64, expires time.Time) (item, bool) {
	gsk, ok := dynamoschema.LastGSK(used, flag)
	if !ok || !dynamoschema.HoldableFlag(flag) {
		return item{}, false
	}

	partition := dynamoschema.LastPK(flagSet)
	names := map[string]string{
		nameAt: dynamoschema.AttrAt, nameGPK: dynamoschema.AttrGPK, nameGSK: dynamoschema.AttrGSK,
		nameExp: dynamoschema.AttrExp,
	}
	values := map[string]types.AttributeValue{valAt: numAttr(used), valGPK: strAttr(partition), valGSK: strAttr(gsk)}
	expression := lastUnbounded

	if !expires.IsZero() {
		expression = lastUpdate
		values[valExp] = numAttr(expires.Unix())
	}

	return item{last: true, input: &dynamodb.UpdateItemInput{
		TableName:                 aws.String(table),
		Key:                       key(partition, flag),
		UpdateExpression:          aws.String(expression),
		ConditionExpression:       aws.String(lastCondition),
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
	}}, true
}
