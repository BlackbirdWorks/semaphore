package dynamodbexporter

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// The names that the update expressions use (placeholders, so that no attribute name can be a reserved word).
const (
	nameC   = "#c"
	nameV   = "#v"
	nameAt  = "#at"
	nameExp = "#exp"
	nameGPK = "#gpk"
	nameGSK = "#gsk"

	valC   = ":c"
	valV   = ":v"
	valAt  = ":at"
	valExp = ":exp"
	valGPK = ":gpk"
	valGSK = ":gsk"
)

// The expressions. A counter item is SET whole: the map of the absolute totals of every flag that this writer counted
// in the shard, never added to. A global table keeps the later write of an item whole, so the later write of one
// writer must be the newer version, and a repeat of a write changes nothing. The condition keeps a version that
// arrives late (an older call of the same writer) from taking the place of a newer one; its refusal is a success, a
// newer version of this writer's item is stored. A last use is set only when it is not older than the stored one, and
// all of its attributes move together, the ones of the index too, in the one conditional update.
const (
	counterUpdate    = "SET " + nameC + " = " + valC + ", " + nameV + " = " + valV + ", " + nameExp + " = " + valExp
	counterCondition = "attribute_not_exists(" + nameV + ") OR " + nameV + " <= " + valV
	lastSet          = "SET " + nameAt + " = " + valAt + ", " + nameGPK + " = " + valGPK + ", " + nameGSK + " = " + valGSK
	lastUpdate       = lastSet + ", " + nameExp + " = " + valExp
	lastUnbounded    = lastSet + " REMOVE " + nameExp
	lastCondition    = "attribute_not_exists(" + nameAt + ") OR " + nameAt + " <= " + valAt
)

// item is one UpdateItem call of a flush. The condition of every item can fail for the one reason that a newer value
// is stored, which is no failure.
type item struct {
	input *dynamodb.UpdateItemInput
	// counter is the counter write of a counter item, last the last-use write of a last-use item; one of them is set.
	counter *write
	last    *lastWrite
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

// itemsOf builds the updates of one flush: the last uses first, then the counters (the order of the plan, so that two
// flushes of the same keys issue the same calls). A last use that cannot be built is left out.
func itemsOf(table, identity string, counters []*write, lasts []lastWrite) []item {
	out := make([]item, 0, len(counters)+len(lasts))

	for i := range lasts {
		made, ok := lastItem(table, lasts[i].key.set, lasts[i].key.flag, lasts[i].at, lasts[i].expire)
		if !ok {
			continue
		}

		made.last = &lasts[i]
		out = append(out, made)
	}

	for i := range counters {
		out = append(out, counterItem(table, identity, counters[i]))
	}

	return out
}

// counterItem is the conditional update that sets the map of the totals of one writer in one part of one shard of one
// bucket.
func counterItem(table, identity string, cnt *write) item {
	totals := make(map[string]types.AttributeValue, len(cnt.counts))
	for flag, count := range cnt.counts {
		totals[flag] = numAttr(count)
	}

	sortKey := dynamoschema.CounterSK(writerKey(identity, cnt.key.generation), cnt.part)

	return item{input: &dynamodb.UpdateItemInput{
		TableName:           aws.String(table),
		Key:                 key(partitionOf(cnt.key), sortKey),
		UpdateExpression:    aws.String(counterUpdate),
		ConditionExpression: aws.String(counterCondition),
		ExpressionAttributeNames: map[string]string{
			nameC:   dynamoschema.AttrCounts,
			nameV:   dynamoschema.AttrVersion,
			nameExp: dynamoschema.AttrExp,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			valC: &types.AttributeValueMemberM{Value: totals}, valV: numAttr(cnt.version), valExp: numAttr(cnt.expire),
		},
	}, counter: cnt}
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
