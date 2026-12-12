package dynamodbstore

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/dynamoitems"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	// maxRound is the most items that one query of a scan evaluates.
	maxRound = 1000
	// roundGrowth is the factor of the size of a query after one that did not fill the page.
	roundGrowth = 2
	// maxRounds is the most queries of one page of a scan: a bound on the work of a page whose range is full of items
	// that are skipped.
	maxRounds = 1000
)

// errRounds is the failure of a page that the bound on queries could not fill.
var errRounds = fmt.Errorf("%w: too many skipped items in the range", store.ErrUnexpectedReply)

// Scan implements [store.Store]. The cursor names the last entry of the previous page by (last use, flag key); the next
// page is the part of the index "last-index" after that position (ExclusiveStartKey) and before the instant, in the
// order (last use, flag key), so a write between two pages moves no other entry and the scan is never
// [store.ErrScanMoved].
//
// A query with Limit evaluates that many index entries and filters afterwards, so a page can come back short while more
// are left: the scan asks again from the LastEvaluatedKey until it has limit+1 entries (the one more tells that a next
// page exists) or the range ends. The first query asks for limit+1 entries, each one after it for twice as many as the
// one before (at most 1,000), and at most 1,000 queries are sent for a page; a page that is still not full then fails
// with [store.ErrUnexpectedReply]. Expired entries and entries that the exporter did not write (see the package
// documentation) are skipped in these rounds.
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	ctx, cancel := s.bound(ctx)
	defer cancel()

	limit, err := page.Size()
	if err != nil {
		return store.KeyPage{}, wrap("scan", err)
	}

	var start item

	endSec := before.UTC().Unix()

	if page.Cursor != "" {
		start, err = position(flagSet, page.Cursor)
		if err != nil {
			return store.KeyPage{}, wrap("scan", err)
		}
	}

	end, ok := dynamoschema.LastGSK(endSec, "")
	if !ok || !dynamoschema.HoldableSet(flagSet) {
		return store.KeyPage{}, nil
	}

	if start != nil && !startBefore(start, end) {
		return store.KeyPage{}, nil
	}

	entries, err := s.collect(ctx, flagSet, end, start, limit)
	if err != nil {
		return store.KeyPage{}, wrap("scan", err)
	}

	out := store.KeyPage{}

	if len(entries) > limit {
		entries = entries[:limit]
		last := entries[limit-1]
		out.Next = store.EncodeCursor(flagSet, last.At.Unix(), last.Key)
	}

	out.Keys = entries

	return out, nil
}

// startBefore reports that the start key of a page is inside the range of the query (DynamoDB refuses one that is not).
func startBefore(start item, end string) bool {
	gsk, _ := dynamoitems.Text(start, dynamoschema.AttrGSK)

	return gsk < end
}

// position is the ExclusiveStartKey of the cursor: the key of the table and of the index of the entry it names, which
// no check of the table can trust, so it holds only a flag that the exporter can have stored and a time that it can
// have written.
func position(flagSet, cursor string) (item, error) {
	at, flag, err := store.ParseCursor(flagSet, cursor)
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	gsk, ok := dynamoschema.LastGSK(at, flag)
	if !ok || !dynamoschema.HoldableFlag(flag) || !dynamoschema.HoldableSet(flagSet) {
		return nil, store.ErrInvalidPage
	}

	partition := dynamoschema.LastPK(flagSet)

	return item{
		dynamoschema.AttrPK: dynamoitems.StrAttr(partition), dynamoschema.AttrSK: dynamoitems.StrAttr(flag),
		dynamoschema.AttrGPK: dynamoitems.StrAttr(partition), dynamoschema.AttrGSK: dynamoitems.StrAttr(gsk),
	}, nil
}

// scanQuery is the query of the index for the entries before end, from start (nil for the first), evaluating at most
// fetch entries. An index cannot be read consistently, so the query does not ask for it.
func (s *Store) scanQuery(partition, end string, now int64, start item, fetch int) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:                aws.String(s.items.Table),
		IndexName:                aws.String(dynamoschema.LastIndex),
		KeyConditionExpression:   aws.String(dynamoitems.KeyCondition),
		FilterExpression:         aws.String(dynamoitems.FilterLive),
		ProjectionExpression:     aws.String(dynamoitems.NameProject),
		ExpressionAttributeNames: dynamoitems.Names(),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			dynamoitems.ValP: dynamoitems.StrAttr(
				partition,
			),
			dynamoitems.ValEnd: dynamoitems.StrAttr(end),
			dynamoitems.ValNow: dynamoitems.NumAttr(now),
		},
		ExclusiveStartKey: start,
		Limit:             roundLimit(fetch),
		ScanIndexForward:  aws.Bool(true),
	}
}

// roundLimit is the Limit of a query that evaluates fetch entries: at least one, at most [maxRound].
func roundLimit(fetch int) *int32 {
	size := int32(maxRound)

	if fetch > 0 && fetch < maxRound {
		size = int32(fetch)
	}

	return aws.Int32(size)
}

// collect reads limit+1 valid entries from the index after start, in rounds.
func (s *Store) collect(
	ctx context.Context, flagSet, end string, start item, limit int,
) ([]store.KeyLastUsed, error) {
	var entries []store.KeyLastUsed

	partition := dynamoschema.LastPK(flagSet)
	now := s.items.Instant()
	fetch := limit + 1

	for range maxRounds {
		err := ctx.Err()
		if err != nil {
			return nil, fmt.Errorf("%w", err)
		}

		var out *dynamodb.QueryOutput

		err = dynamoitems.Guarded(func() error {
			var callErr error

			out, callErr = s.items.Client.Query(ctx, s.scanQuery(partition, end, now, start, fetch))
			if callErr != nil {
				return dynamoitems.Reduced(callErr)
			}

			return nil
		})
		if err != nil {
			return nil, wrapped(err)
		}

		if out == nil {
			return nil, fmt.Errorf("%w", store.ErrUnexpectedReply)
		}

		for _, held := range out.Items {
			got, ok := dynamoitems.ReadLast(held, flagSet, now)
			if !ok {
				continue
			}

			entries = append(entries, store.KeyLastUsed{Key: got.Flag, At: time.Unix(got.At, 0).UTC(), Seen: true})
			if len(entries) > limit {
				return entries, nil
			}
		}

		// no key to continue from: the range is over
		if len(out.LastEvaluatedKey) == 0 {
			return entries, nil
		}

		start = out.LastEvaluatedKey
		fetch = max(limit+1-len(entries), min(fetch*roundGrowth, maxRound))
	}

	return nil, fmt.Errorf("%w", errRounds)
}
