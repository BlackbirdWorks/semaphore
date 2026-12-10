// Package valkeystore is the store adapter of the segment writer over a valkey-go client that the caller owns: a
// single node, a sentinel set or a cluster. The writer never closes the client. Give it a client that is instrumented
// (the valkeyotel package of valkey-go) and every command is a client span.
package valkeystore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var (
	// ErrNilClient is returned by [New] for a nil client.
	ErrNilClient = errors.New("segments: nil valkey client")
	// ErrUnsupported is returned for a call that the layout of the segment cannot do: a whole replacement of the keys
	// layout.
	ErrUnsupported = errors.New("segments: the keys layout cannot be replaced whole")
	// ErrReply is returned for an answer that is not the one of the command.
	ErrReply = errors.New("segments: unexpected reply")
)

// lookupBatch is how many ids one lookup command carries.
const lookupBatch = 1000

// Store is a [store.Store] over a valkey-go client.
type Store struct {
	client valkey.Client
	admin  *valkeyadmin.Store
}

var _ store.Store = (*Store)(nil)

// New returns a store over the client.
func New(client valkey.Client) (*Store, error) {
	if client == nil {
		return nil, ErrNilClient
	}

	return &Store{client: client, admin: valkeyadmin.New(client)}, nil
}

func keysOf(ref *store.Ref, token string) (segmentadmin.RunKeys, error) {
	keys, err := segmentadmin.ImportKeys(ref.Key, token)
	if err != nil {
		return keys, fmt.Errorf("keys of the segment: %w", err)
	}

	return keys, nil
}

// Lock implements [store.Store].
func (s *Store) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	keys, err := keysOf(ref, token)
	if err != nil {
		return false, err
	}

	held, err := s.admin.Lock(ctx, keys.Lock, token, ttl)
	if err != nil {
		return false, fmt.Errorf("lock: %w", err)
	}

	return held, nil
}

// Unlock implements [store.Store].
func (s *Store) Unlock(ctx context.Context, ref *store.Ref, token string) error {
	keys, err := keysOf(ref, token)
	if err != nil {
		return err
	}

	err = s.admin.Unlock(ctx, keys.Lock, keys.Last, keys.Committed, token)
	if err != nil {
		return fmt.Errorf("unlock: %w", err)
	}

	return nil
}

// Scan implements [store.Store]: SSCAN of the set, or SCAN of the member keys on every master.
func (s *Store) Scan(ctx context.Context, ref *store.Ref, page func(ids []string) error) error {
	if ref.Layout != store.LayoutKeys {
		err := s.admin.EachMember(ctx, ref.Key, page)
		if err != nil {
			return fmt.Errorf("scan the set: %w", err)
		}

		return nil
	}

	keys, err := keysOf(ref, "")
	if err != nil {
		return err
	}

	skip := append([]string{keys.Lock}, ref.Reserved...)

	err = s.admin.EachKey(ctx, ref.Key, func(found []string) error {
		ids := make([]string, 0, len(found))

		for _, key := range found {
			if len(key) == len(ref.Key) || slices.Contains(skip, key) {
				continue
			}

			ids = append(ids, key[len(ref.Key):])
		}

		return page(ids)
	})
	if err != nil {
		return fmt.Errorf("scan the member keys: %w", err)
	}

	return nil
}

// Contains implements [store.Store]: SMISMEMBER for a set, EXISTS for each member key, in one pipeline.
func (s *Store) Contains(ctx context.Context, ref *store.Ref, ids []string) ([]bool, error) {
	var cmds valkey.Commands

	for batch := range slices.Chunk(ids, lookupBatch) {
		if ref.Layout == store.LayoutKeys {
			for _, id := range batch {
				cmds = append(cmds, s.client.B().Exists().Key(ref.Key+id).Build())
			}

			continue
		}

		cmds = append(cmds, s.client.B().Smismember().Key(ref.Key).Member(batch...).Build())
	}

	out := make([]bool, 0, len(ids))

	for _, res := range s.client.DoMulti(ctx, cmds...) {
		if ref.Layout == store.LayoutKeys {
			n, err := res.AsInt64()
			if err != nil {
				return nil, fmt.Errorf("EXISTS: %w", err)
			}

			out = append(out, n > 0)

			continue
		}

		flags, err := res.AsIntSlice()
		if err != nil {
			return nil, fmt.Errorf("SMISMEMBER: %w", err)
		}

		for _, flag := range flags {
			out = append(out, flag > 0)
		}
	}

	if len(out) != len(ids) {
		return nil, fmt.Errorf("%w: %d answers for %d ids", ErrReply, len(out), len(ids))
	}

	return out, nil
}

// Apply implements [store.Store].
func (s *Store) Apply(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	if ref.Layout == store.LayoutKeys {
		return s.applyKeys(ctx, ref, change)
	}

	keys, err := keysOf(ref, change.Token)
	if err != nil {
		return 0, false, err
	}

	changed, held, err := s.admin.ApplySet(ctx, &segmentadmin.Apply{
		Lock: keys.Lock, Token: change.Token, Key: ref.Key, Batches: change.Batches, TTL: change.TTL,
		Remove: change.Remove,
	})
	if err != nil {
		return changed, held, fmt.Errorf("apply: %w", err)
	}

	return changed, held, nil
}

// Replace implements [store.Store]: the staged import with the atomic swap of segmentadmin, under the lock that the
// token holds. The version key is not touched: the writer announces.
func (s *Store) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) error {
	if ref.Layout == store.LayoutKeys {
		return ErrUnsupported
	}

	next, stop := iter.Pull(rep.IDs)
	defer stop()

	target := &segmentadmin.Target{Name: ref.Name, Key: ref.Key, Layout: redisproto.LayoutSet}

	_, err := segmentadmin.Import(ctx, s.admin, target, &pulled{next: next}, segmentadmin.ImportOptions{
		Token: rep.Token, BatchSize: rep.BatchSize, TempTTL: rep.TTL, AllowEmpty: rep.AllowEmpty,
	})
	if err != nil {
		return fmt.Errorf("swap: %w", err)
	}

	return nil
}

// pulled is a [segmentadmin.Source] over a pull iterator of ids.
type pulled struct {
	next func() (string, bool)
	line int
}

// Next implements [segmentadmin.Source].
func (p *pulled) Next() (segmentadmin.Record, error) {
	id, ok := p.next()
	if !ok {
		return segmentadmin.Record{Line: p.line}, io.EOF
	}

	p.line++

	return segmentadmin.Record{ID: id, Line: p.line}, nil
}

// Count implements [store.Store].
func (s *Store) Count(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	if ref.Layout == store.LayoutKeys {
		count, more, err := s.admin.CountKeys(ctx, ref.Key, limit)
		if err != nil {
			return int64(count), more, fmt.Errorf("count: %w", err)
		}

		return int64(count), more, nil
	}

	card, err := s.admin.SCard(ctx, ref.Key)
	if err != nil {
		return 0, false, fmt.Errorf("count: %w", err)
	}

	return card, false, nil
}

// Announce implements [store.Store].
func (s *Store) Announce(ctx context.Context, key, value string) error {
	err := s.admin.SetValue(ctx, key, value)
	if err != nil {
		return fmt.Errorf("announce: %w", err)
	}

	return nil
}

// Value implements [store.Store].
func (s *Store) Value(ctx context.Context, key string) (string, bool, error) {
	value, ok, err := s.admin.Value(ctx, key)
	if err != nil {
		return "", false, fmt.Errorf("value: %w", err)
	}

	return value, ok, nil
}

// WriteMeta implements [store.Store].
func (s *Store) WriteMeta(ctx context.Context, key string, meta *store.MetaWrite) (int64, error) {
	version, err := s.admin.WriteMeta(ctx, key, &segmentadmin.MetaWrite{
		UpdatedAt: meta.UpdatedAt, Layout: meta.Layout, Mode: meta.Mode, Members: meta.Members, Relative: meta.Relative,
	})
	if err != nil {
		return 0, fmt.Errorf("write the metadata: %w", err)
	}

	return version, nil
}

// Meta implements [store.Store].
func (s *Store) Meta(ctx context.Context, key string) ([]store.Field, bool, error) {
	fields, ok, err := s.admin.Fields(ctx, key)
	if err != nil {
		return nil, false, fmt.Errorf("read the metadata: %w", err)
	}

	out := make([]store.Field, len(fields))
	for i, field := range fields {
		out[i] = store.Field{Name: field.Name, Value: field.Value}
	}

	return out, ok, nil
}

func (s *Store) applyKeys(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	var keys []string

	for _, batch := range change.Batches {
		for _, id := range batch {
			keys = append(keys, ref.Key+id)
		}
	}

	if change.Remove {
		removed, _, err := s.admin.Unlink(ctx, keys...)
		if err != nil {
			return removed, true, fmt.Errorf("remove the member keys: %w", err)
		}

		return removed, true, nil
	}

	created, err := s.admin.SetKeys(ctx, keys)
	if err != nil {
		return created, true, fmt.Errorf("create the member keys: %w", err)
	}

	return created, true, nil
}
