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

// attrDelivery is the attribute that names the delivery of the write: a short hash of its first record.
const attrDelivery = "f"

// The names that the update expressions use (placeholders, so that no attribute name can be a reserved word).
const (
	nameN   = "#n"
	nameAt  = "#at"
	nameExp = "#exp"
	nameF   = "#f"
	nameGPK = "#gpk"
	nameGSK = "#gsk"

	valN   = ":n"
	valAt  = ":at"
	valExp = ":exp"
	valF   = ":f"
	valM   = ":m"
	valGPK = ":gpk"
	valGSK = ":gsk"
)

// The expressions. A counter is SET to the absolute total of ONE writer (the key holds the writer), never added to: a
// global table keeps the later write of an item whole, so the later write of one writer must be the larger total, and
// a repeat of a write changes nothing. The condition keeps a total that arrives late (an older call of the same
// writer) from taking the place of a larger one. A last use is set only when it is not older than the stored one, and
// all of its attributes move together, the ones of the index too, in the one conditional update.
const (
	counterUpdate = "SET " + nameN + " = " + valN + ", " + nameExp + " = " + valExp + ", " + nameF + " = " + valF
	// counterCondition lets a write through when the stored total is not above what this writer has counted (valM,
	// which is lower than the stored one only while a replica lags), or when it is the earlier attempt of the same
	// delivery (the same first record, valF), which can only be lower than the repeat. Anything else is a total that an
	// attempt left that the writer did not count: the exporter reads it back from the refusal and writes on top of it.
	counterCondition = "attribute_not_exists(" + nameN + ") OR " + nameN + " <= " + valM + " OR (" + nameF + " = " + valF +
		" AND " + nameN + " <= " + valN + ")"
	lastSet          = "SET " + nameAt + " = " + valAt + ", " + nameGPK + " = " + valGPK + ", " + nameGSK + " = " + valGSK
	lastUpdate       = lastSet + ", " + nameExp + " = " + valExp
	lastUnbounded    = lastSet + " REMOVE " + nameExp
	lastCondition    = "attribute_not_exists(" + nameAt + ") OR " + nameAt + " <= " + valAt
)

// item is one UpdateItem call of a flush. The condition of every item can fail for the one reason that a newer value
// is stored, which is no failure.
type item struct {
	input *dynamodb.UpdateItemInput
	// counter is the plan entry of a counter item, nil for a last use; the exporter changes its base when the answer
	// shows a stored total that it did not count.
	counter *counter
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

// itemsOf builds the updates of one flush: the last uses first, then the hourly and the daily counters, flag sets,
// buckets and flags in bytewise order, so that two flushes of the same keys issue the same calls. A flag set or flag
// that DynamoDB cannot hold (see [dynamoschema.HoldableSet] and [dynamoschema.HoldableFlag]) is left out and counted
// in skipped, once for each flag that has a last use. The counters come from the plan of the ledger.
func itemsOf(table string, batch usagefold.Batch, counters []counter) ([]item, int) {
	var (
		last    []item
		skipped int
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
	}

	for i := range counters {
		last = append(last, counterItem(table, &counters[i]))
	}

	return last, skipped
}

// counterItem is the conditional update that sets the total of one writer in one bucket.
func counterItem(table string, c *counter) item {
	partition := dynamoschema.HourPK(c.key.set, time.Unix(c.key.start, 0))
	if c.key.day {
		partition = dynamoschema.DayPK(c.key.set, time.Unix(c.key.start, 0))
	}

	return item{input: &dynamodb.UpdateItemInput{
		TableName:                aws.String(table),
		Key:                      key(partition, dynamoschema.CounterSK(c.key.flag, c.writer)),
		UpdateExpression:         aws.String(counterUpdate),
		ConditionExpression:      aws.String(counterCondition),
		ExpressionAttributeNames: map[string]string{
			nameN: dynamoschema.AttrN, nameExp: dynamoschema.AttrExp, nameF: attrDelivery,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			valN: numAttr(c.base + c.delta), valExp: numAttr(c.expire.Unix()), valF: strAttr(c.delivery),
			valM: numAttr(c.base),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	}, counter: c}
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

	return item{input: &dynamodb.UpdateItemInput{
		TableName:                 aws.String(table),
		Key:                       key(partition, flag),
		UpdateExpression:          aws.String(expression),
		ConditionExpression:       aws.String(lastCondition),
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
	}}, true
}
