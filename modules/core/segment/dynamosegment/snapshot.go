package dynamosegment

import (
	"context"
	"fmt"
	"iter"
	"math"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
)

// Capabilities states what the provider serves, for the check of a definition before any connection is opened: the
// lookup mode, the snapshot mode, the versions, the size of a set and the metadata of the writer. The values are typed
// nil pointers and are only read for being set.
func Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider:  (*Provider)(nil),
		Source:    (*Provider)(nil),
		Versioner: (*Provider)(nil),
		// a version that moved opens the consistent window of the provider that read it
		VersionerKeepsState: true,
		Sizer:               (*Provider)(nil),
		Meta:                (*Provider)(nil),
		// the item of a segment is named by the segment, and the version of an explicit definition is an item of the table
		RefusesKey: true,
		// an omitted layout of a lookup segment is the keys layout
		LookupLayout: segment.LayoutKeys,
	}
}

// failure turns the error of a call into the error that the provider returns: the class only, never the text of the
// client (it holds the endpoint, the table and a request id).
func (p *Provider) failure(ctx, callCtx context.Context, err error) error {
	class := p.classifierFor(ctx, callCtx)(err)
	p.record(class)

	return fmt.Errorf("dynamodb segment: %w", sentinelOf(class, segmentcall.CallerDeadlineOf(ctx)))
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

	if cfg.unsupportedFormat.Load() {
		return "", fmt.Errorf("dynamodb segment: %q: %w", name, ErrUnsupportedFormat)
	}

	if cfg.versionKey == "" {
		if !cfg.metaVersion {
			return "", fmt.Errorf("%w: %q", ErrNoVersionKey, name)
		}

		ctxErr := ctx.Err()
		if ctxErr != nil {
			return "", fmt.Errorf("dynamodb segment: version of %q: %w", name, ctxErr)
		}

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
		class := failureClass(res.class)

		return "", fmt.Errorf(
			"dynamodb segment: version of %q: %w", name,
			sentinelOf(class, segmentcall.CallerDeadlineOf(ctx)),
		)
	}

	token := segment.AbsentVersion

	if held, ok := res.items[key]; ok {
		if explicit, found := dynamoproto.ExplicitVersion(held.raw); found {
			token = explicit
		}
	}

	p.noteToken(name, token)

	return token, nil
}

// Members implements [segment.SnapshotSource] for the set layout: a Query of the one item of the segment, with a
// consistent read. A set that has no item (an empty set has none) is reported as [segment.ErrSegmentMissing], whatever
// the MissingKey of the provider: what a missing segment means for the snapshot is the policy of the holder. An item
// with no attribute ids is an empty set (the service removes the attribute with the last member); an item whose ids is
// not a String Set ends the pull with an error that wraps [ErrServer], as a key of another type does on Valkey. The
// keys layout is refused with [ErrSnapshotLayout]: its members are the partition keys of items, which the relay does
// not list. A call that fails ends the pull with an error that names the class only; the holder keeps its last good
// set.
func (p *Provider) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		cfg, err := p.segmentConfigOf(name)
		if err != nil {
			yield("", err)

			return
		}

		if cfg.unsupportedFormat.Load() {
			yield("", fmt.Errorf("dynamodb segment: %q: %w", name, ErrUnsupportedFormat))

			return
		}

		if cfg.layout != LayoutSet {
			yield("", fmt.Errorf("%w: %q", ErrSnapshotLayout, name))

			return
		}

		if !p.admit() {
			yield("", ErrClosed)

			return
		}
		defer p.inflight.Done()

		found, ok := p.queryItem(ctx, name, yield)
		if ok && !found {
			yield("", fmt.Errorf("dynamodb segment: %q: %w", name, segment.ErrSegmentMissing))
		}
	}
}

// queryItem yields the ids of the set item of a segment. It reports whether the item exists, and false as the second
// value when it stopped on an error or because the consumer stopped.
func (p *Provider) queryItem(ctx context.Context, name string, yield func(string, error) bool) (bool, bool) {
	input := &dynamodb.QueryInput{
		TableName:              aws.String(p.table),
		ConsistentRead:         aws.Bool(true),
		KeyConditionExpression: aws.String("#pk = :pk AND #sk = :sk"),
		ProjectionExpression:   aws.String("#ids"),
		ExpressionAttributeNames: map[string]string{
			"#pk": dynamoproto.AttrPK, "#sk": dynamoproto.AttrSK, "#ids": dynamoproto.AttrIDs,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(name)},
			":sk": &types.AttributeValueMemberS{Value: dynamoproto.SKSet},
		},
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	out, err := p.client.Query(callCtx, input)
	if err != nil {
		yield("", p.failure(ctx, callCtx, err))

		return false, false
	}

	p.record(ClassNone)

	for _, attrs := range out.Items {
		held := itemOf(attrs)
		if held.idsBad {
			// the item answered, and its ids is not a String Set: the store works, the item is not what the table model says
			p.record(ClassServer)
			yield("", fmt.Errorf("%w: dynamodb segment: %q: the attribute ids is not a String Set", ErrServer, name))

			return false, false
		}

		for _, id := range held.ids {
			if !yield(id, nil) {
				return true, false
			}
		}
	}

	return len(out.Items) > 0, true
}

// Size implements [segment.Sizer], the size check of the resolver that holds a small lookup set whole: the count of
// the writer in the metadata item when there is one (read by the metadata watch), else the count of the ids of the one
// item of the segment (0 for a segment with no item). The keys layout is never held, as on Valkey: its size is
// reported as larger than any cache, which says "too large to hold" without a call.
func (p *Provider) Size(ctx context.Context, name string) (int, error) {
	if p.closed.Load() {
		return 0, ErrClosed
	}

	ctxErr := ctx.Err()
	if ctxErr != nil {
		return 0, fmt.Errorf("segment size: %w", ctxErr)
	}

	cfg, err := p.segmentConfigOf(name)
	if err != nil {
		return 0, err
	}

	if cfg.unsupportedFormat.Load() {
		return 0, fmt.Errorf("dynamodb segment: %q: %w", name, ErrUnsupportedFormat)
	}

	if cfg.layout != LayoutSet {
		return math.MaxInt, nil
	}

	p.metaMu.Lock()
	entry := p.meta[name]
	failure := p.failed[name]
	p.metaMu.Unlock()

	if failure != nil {
		return 0, failure
	}

	if entry.found && entry.meta.HasMembers {
		return int(entry.meta.Members), nil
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
