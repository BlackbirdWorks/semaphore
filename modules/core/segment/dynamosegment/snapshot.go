package dynamosegment

import (
	"context"
	"fmt"
	"iter"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// Capabilities states what the provider serves, for the check of a definition before any connection is opened: the
// lookup mode, the snapshot mode, the versions, the size of a set and the metadata of the writer. The values are typed
// nil pointers and are only read for being set.
func Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider:  (*Provider)(nil),
		Source:    (*Provider)(nil),
		Versioner: (*Provider)(nil),
		Sizer:     (*Provider)(nil),
		Meta:      (*Provider)(nil),
		// the Sizer and the Source serve the keys layout too: a Query of the partition, bounded by the hold limit
		HoldsKeys: true,
		// the item of a segment is named by the segment, and the version of an explicit definition is an item of the table
		RefusesKey: true,
	}
}

// failure turns the error of a call into the error that the provider returns: the class only, never the text of the
// client (it holds the endpoint, the table and a request id).
func (p *Provider) failure(ctx, callCtx context.Context, err error) error {
	class := p.classifierFor(ctx, callCtx)(err)
	p.record(class)

	return fmt.Errorf("dynamodb segment: %w", sentinelOf(class, redisproto.CallerDeadline(ctx.Err())))
}

// Version implements [segment.Versioner]. A definition with an explicit version item (version.key) reads the attribute
// version of the item (pk = the key, sk "meta"), as text after "v:"; a missing item or attribute is
// [segment.AbsentVersion], which no stored value can be equal to. Without it the version of a snapshot segment is
// the token of its metadata item, which the last RefreshMeta read; a segment with no metadata item has no version: the
// error wraps [segment.ErrNoVersion].
func (p *Provider) Version(ctx context.Context, name string) (string, error) {
	cfg, err := p.segmentConfigOf(name)
	if err != nil {
		return "", err
	}

	if cfg.versionKey == "" {
		token, ok, metaErr := p.metaVersion(name)
		if metaErr != nil {
			return "", metaErr
		}

		if ok {
			return token, nil
		}

		return "", fmt.Errorf("%w: %q", ErrNoVersionKey, name)
	}

	if !p.admit() {
		return "", ErrClosed
	}
	defer p.inflight.Done()

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	key := itemKey{pk: cfg.versionKey, sk: dynamoproto.SKMeta}
	res := p.fetchKeys(callCtx, p.classifierFor(ctx, callCtx), []itemKey{key}, true)
	p.record(res.class)

	if _, failed := res.failed[key]; failed {
		return "", fmt.Errorf(
			"dynamodb segment: version of %q: %w",
			name,
			sentinelOf(max(res.class, ClassUnavailable), false),
		)
	}

	if held, ok := res.items[key]; ok {
		if token, found := dynamoproto.ExplicitVersion(held.raw); found {
			return token, nil
		}
	}

	return segment.AbsentVersion, nil
}

// generationOf returns the entry of a segment, reading its metadata first when no read completed.
func (p *Provider) generationOf(ctx context.Context, name string) (metaEntry, error) {
	entry := p.entryOf(name)
	if entry.read {
		return entry, nil
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	res, _ := p.readMeta(callCtx, p.classifierFor(ctx, callCtx), []string{name})
	p.record(res.class)

	if _, failed := res.failed[metaKeyOf(name)]; failed {
		return metaEntry{}, fmt.Errorf("dynamodb segment: metadata of %q: %w", name,
			sentinelOf(max(res.class, ClassUnavailable), false))
	}

	return p.entryOf(name), nil
}

// Members implements [segment.SnapshotSource]. The set layout is a Query of the set item of the current generation (one
// item, at most 400 KB) with a consistent read. The keys layout is a Query of the member items of the partition with
// only the sort key, a page (1 MB) at a time, until the consumer stops: the resolver stops when the set is too large to
// hold. A segment with no metadata item and no item is reported as [segment.ErrSegmentMissing]: an existing empty
// segment (a metadata item) yields nothing. A page that fails ends the pull with an error that names the class only;
// the holder keeps its last good set.
func (p *Provider) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		cfg, err := p.segmentConfigOf(name)
		if err != nil {
			yield("", err)

			return
		}

		if !p.admit() {
			yield("", ErrClosed)

			return
		}
		defer p.inflight.Done()

		entry, err := p.generationOf(ctx, name)
		if err != nil {
			yield("", err)

			return
		}

		var seen, ok bool
		if cfg.layout == LayoutKeys {
			seen, ok = p.queryKeys(ctx, name, entry.meta.Gen, yield)
		} else {
			seen, ok = p.queryItem(ctx, name, entry.meta.Gen, yield)
		}

		if ok && !seen && !entry.found {
			yield("", fmt.Errorf("dynamodb segment: %q: %w", name, segment.ErrSegmentMissing))
		}
	}
}

// queryItem yields the ids of the set item of one generation. It reports whether the item exists, and false as the
// second value when it stopped on an error or because the consumer stopped.
func (p *Provider) queryItem(
	ctx context.Context, name string, gen int64, yield func(string, error) bool,
) (bool, bool) {
	input := &dynamodb.QueryInput{
		TableName:              aws.String(p.table),
		ConsistentRead:         aws.Bool(true),
		KeyConditionExpression: aws.String("#pk = :pk AND #sk = :sk"),
		ProjectionExpression:   aws.String("#ids"),
		ExpressionAttributeNames: map[string]string{
			"#pk": dynamoproto.AttrPK, "#sk": dynamoproto.AttrSK, "#ids": dynamoproto.AttrIDs,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": &types.AttributeValueMemberS{Value: dynamoproto.MemberPK(name, gen)},
			":sk": &types.AttributeValueMemberS{Value: dynamoproto.SKSet},
		},
	}

	out, err := p.queryPage(ctx, input)
	if err != nil {
		yield("", err)

		return false, false
	}

	for _, attrs := range out.Items {
		for _, id := range itemOf(attrs).ids {
			if !yield(id, nil) {
				return true, false
			}
		}
	}

	return len(out.Items) > 0, true
}

func (p *Provider) queryPage(ctx context.Context, input *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	out, err := p.client.Query(callCtx, input)
	if err != nil {
		return nil, p.failure(ctx, callCtx, err)
	}

	return out, nil
}

// Size implements [segment.Sizer], the size check of the resolver that holds a small lookup set whole. The count of the
// writer in the metadata item answers it when there is one (it was read with the metadata of the connection). Without
// it the set layout counts the ids of its one item (at most 400 KB), and the keys layout counts the member items with
// a Query that selects only the count, a page (1 MB) at a time, stopped once the count is past the hold limit of the
// segment ([SegmentOptions.HoldLimit]): a larger count is not exact, it only says "too large to hold". A segment with
// no member is 0.
func (p *Provider) Size(ctx context.Context, name string) (int, error) {
	cfg, err := p.segmentConfigOf(name)
	if err != nil {
		return 0, err
	}

	entry, err := p.generationOf(ctx, name)
	if err != nil {
		return 0, err
	}

	if entry.found && entry.meta.HasMembers {
		return int(entry.meta.Members), nil
	}

	if !p.admit() {
		return 0, ErrClosed
	}
	defer p.inflight.Done()

	if cfg.layout == LayoutKeys {
		return p.countKeys(ctx, name, entry.meta.Gen, cfg.holdLimit)
	}

	count := 0

	for _, memberErr := range p.Members(ctx, name) {
		if memberErr != nil {
			if segmentMissing(memberErr) {
				return 0, nil
			}

			return 0, memberErr
		}

		count++
	}

	return count, nil
}

// keysQuery is the Query of the member items of one generation of a keys segment.
func (p *Provider) keysQuery(name string, gen int64) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:              aws.String(p.table),
		ConsistentRead:         aws.Bool(p.consistent),
		KeyConditionExpression: aws.String("#pk = :pk AND begins_with(#sk, :prefix)"),
		ExpressionAttributeNames: map[string]string{
			"#pk": dynamoproto.AttrPK, "#sk": dynamoproto.AttrSK,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":     &types.AttributeValueMemberS{Value: dynamoproto.MemberPK(name, gen)},
			":prefix": &types.AttributeValueMemberS{Value: dynamoproto.SKMemberPrefix},
		},
	}
}

// countKeys counts the member items of a keys segment, a page at a time, and stops as soon as the count is above limit.
func (p *Provider) countKeys(ctx context.Context, name string, gen int64, limit int) (int, error) {
	input := p.keysQuery(name, gen)
	input.Select = types.SelectCount
	count := 0

	for {
		out, err := p.queryPage(ctx, input)
		if err != nil {
			return 0, err
		}

		count += int(out.Count)

		if count > limit || len(out.LastEvaluatedKey) == 0 {
			return count, nil
		}

		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// queryKeys yields the ids of the member items of a keys segment: a Query of the partition with only the sort key,
// a page at a time (1 MB), until the consumer stops (the resolver stops when the set is too large to hold). It reports
// whether it saw an item, and false as the second value when it stopped on an error or because the consumer stopped.
func (p *Provider) queryKeys(
	ctx context.Context, name string, gen int64, yield func(string, error) bool,
) (bool, bool) {
	input := p.keysQuery(name, gen)
	input.ProjectionExpression = aws.String("#sk")

	seen := false

	for {
		out, err := p.queryPage(ctx, input)
		if err != nil {
			yield("", err)

			return seen, false
		}

		for _, attrs := range out.Items {
			sortKey, ok := attrs[dynamoproto.AttrSK].(*types.AttributeValueMemberS)
			if !ok {
				continue
			}

			seen = true

			if id, isMember := dynamoproto.IDOf(sortKey.Value); isMember && !yield(id, nil) {
				return seen, false
			}
		}

		if len(out.LastEvaluatedKey) == 0 {
			return seen, true
		}

		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}
