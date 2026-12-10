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
		return "", fmt.Errorf("dynamodb segment: version of %q: %w", name, sentinelOf(max(res.class, ClassUnavailable), false))
	}

	if held, ok := res.items[key]; ok {
		if token, found := dynamoproto.ExplicitVersion(held.raw); found {
			return token, nil
		}
	}

	return segment.AbsentVersion, nil
}

// layoutOK refuses the keys layout for the calls that read a whole set.
func (p *Provider) layoutOK(name string) (*segmentConfig, error) {
	cfg, err := p.segmentConfigOf(name)
	if err != nil {
		return nil, err
	}

	if cfg.layout != LayoutSet {
		return nil, fmt.Errorf("%w: %q", ErrSnapshotLayout, name)
	}

	return cfg, nil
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

// Members implements [segment.SnapshotSource] for the set layout: a Query of the shard items of the current generation,
// a page at a time (1 MB), with consistent reads, streamed as they arrive. A segment with no metadata item and no
// shard item is reported as [segment.ErrSegmentMissing]: an existing empty segment (a metadata item) yields nothing.
// The keys layout is refused with [ErrSnapshotLayout]. A page that fails ends the pull with an error that names the
// class only; the holder keeps its last good set.
func (p *Provider) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		_, err := p.layoutOK(name)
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

		seen, ok := p.queryShards(ctx, name, entry.meta.Gen, yield)
		if ok && !seen && !entry.found {
			yield("", fmt.Errorf("dynamodb segment: %q: %w", name, segment.ErrSegmentMissing))
		}
	}
}

// queryShards yields the ids of the shard items of one generation. It reports whether it saw a shard item, and false
// as the second value when it stopped on an error or because the consumer stopped.
func (p *Provider) queryShards(
	ctx context.Context, name string, gen int64, yield func(string, error) bool,
) (bool, bool) {
	input := &dynamodb.QueryInput{
		TableName:              aws.String(p.table),
		ConsistentRead:         aws.Bool(true),
		KeyConditionExpression: aws.String("#pk = :pk AND begins_with(#sk, :prefix)"),
		ProjectionExpression:   aws.String("#ids"),
		ExpressionAttributeNames: map[string]string{
			"#pk": dynamoproto.AttrPK, "#sk": dynamoproto.AttrSK, "#ids": dynamoproto.AttrIDs,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":     &types.AttributeValueMemberS{Value: dynamoproto.MemberPK(name, gen)},
			":prefix": &types.AttributeValueMemberS{Value: dynamoproto.SKSetPrefix},
		},
	}

	seen := false

	for pages := 0; ; pages++ {
		if pages >= MaxQueryPages {
			p.record(ClassProtocol)
			yield("", fmt.Errorf("dynamodb segment: %q: too many pages: %w", name, ErrProtocol))

			return seen, false
		}

		out, err := p.queryPage(ctx, input)
		if err != nil {
			yield("", err)

			return seen, false
		}

		for _, attrs := range out.Items {
			seen = true

			for _, id := range itemOf(attrs).ids {
				if !yield(id, nil) {
					return seen, false
				}
			}
		}

		if len(out.LastEvaluatedKey) == 0 {
			return seen, true
		}

		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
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

// Size implements [segment.Sizer] for the set layout: the member count that the writer recorded in the metadata item
// when there is one, else the count of the ids of a Query of the shard items (a segment with no member is 0). The keys
// layout is refused with [ErrSnapshotLayout]: it has no cheap count.
func (p *Provider) Size(ctx context.Context, name string) (int, error) {
	_, err := p.layoutOK(name)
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

	count := 0

	for _, err := range p.Members(ctx, name) {
		if err != nil {
			if segmentMissing(err) {
				return 0, nil
			}

			return 0, err
		}

		count++
	}

	return count, nil
}
