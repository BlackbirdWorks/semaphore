//go:build !docker

package dynamostore_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// TestWriter_callThatWritesNothingLeavesTheTable: a call that is refused before its first write, a dry run, and a call
// that has nothing to change take the lock, and the release then leaves no item behind for a segment that had no
// record: the table is as it was.
func TestWriter_callThatWritesNothingLeavesTheTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call      func(t *testing.T, env *unit) error
		name      string
		wantErr   error
		wantItems int
	}{
		{
			name: "a refused Set",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(t.Context(), segSet, idsOfLen(0, 40000))

				return err
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantItems: 0,
		},
		{
			name: "a refused Add",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Add(t.Context(), segSet, idsOfLen(0, 40000))

				return err
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantItems: 0,
		},
		{
			name: "a dry run",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(t.Context(), segSet, idsOfLen(0, 10), segments.WithDryRun())

				return err
			},
			wantItems: 0,
		},
		{
			name: "a Remove of members that are not there",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Remove(t.Context(), segKeys, []string{"nobody"})

				return err
			},
			wantItems: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			before := env.fake.count("")

			err := tt.call(t, env)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, [2]int{0, tt.wantItems}, [2]int{before, env.fake.count("")})
		})
	}
}

// TestStore_Unlock_deletesABareItem: the release removes the lock attributes, and deletes the item when nothing but its
// keys is left; it keeps an item that holds a record or a mark, and never deletes an item that another writer has
// taken since.
func TestStore_Unlock_deletesABareItem(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare   func(t *testing.T, env *unit)
		name      string
		wantItems int
		wantOwner string
	}{
		{
			name:      "no record: the item goes",
			prepare:   func(*testing.T, *unit) {},
			wantItems: 0,
		},
		{
			name: "a record stays",
			prepare: func(t *testing.T, env *unit) {
				t.Helper()

				_, err := env.store.WriteMeta(t.Context(), segments.MetaKey("", segSet), &store.MetaWrite{
					UpdatedAt: time.Unix(1, 0).UTC(), Layout: store.LayoutSet, Mode: "snapshot",
				})
				require.NoError(t, err)
			},
			wantItems: 1,
		},
		{
			name: "a pending mark stays",
			prepare: func(t *testing.T, env *unit) {
				t.Helper()

				_, err := env.store.SetPending(t.Context(), segments.MetaKey("", segSet), "change-1")
				require.NoError(t, err)
			},
			wantItems: 1,
		},
		{
			name: "another writer took the lock between the release and the delete",
			prepare: func(_ *testing.T, env *unit) {
				env.fake.before = func(op string, _ int) error {
					if op != "DeleteItem" {
						return nil
					}

					item := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta)
					item[dynamoproto.AttrLockOwner] = str(ownerB)
					env.fake.put(item)

					return nil
				}
			},
			wantItems: 1, wantOwner: ownerB,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := &store.Ref{Name: segSet, Layout: store.LayoutSet, Key: segSet}

			tt.prepare(t, env)

			held, err := env.store.Lock(t.Context(), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			require.NoError(t, env.store.Unlock(t.Context(), ref, ownerA))

			owner, _ := env.lock(segSet)
			assert.Equal(t, [2]any{tt.wantItems, tt.wantOwner}, [2]any{env.fake.count(""), owner})
		})
	}
}

// TestStore_Unlock_failuresAreReported: a failed release or a failed delete is an error of the call.
func TestStore_Unlock_failuresAreReported(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		failOp string
		want   string
	}{
		{name: "the update fails", failOp: "UpdateItem", want: "UpdateItem unlock"},
		{name: "the delete fails", failOp: "DeleteItem", want: "DeleteItem unlock"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := &store.Ref{Name: segSet, Layout: store.LayoutSet, Key: segSet}

			held, err := env.store.Lock(t.Context(), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			env.fake.before = func(op string, _ int) error {
				if op == tt.failOp {
					return errInjected
				}

				return nil
			}

			err = env.store.Unlock(t.Context(), ref, ownerA)
			require.ErrorIs(t, err, errInjected)
			assert.ErrorContains(t, err, tt.want)
		})
	}
}


// TestStore_Lock_itemIsNoRecordForTheRelay: while a writer holds the lock of a segment that has no record, the item
// holds only the keys and the lock; the decoder that the relay's provider uses reads it as "no change recorded".
func TestStore_Lock_itemIsNoRecordForTheRelay(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ref := &store.Ref{Name: segSet, Layout: store.LayoutSet, Key: segSet}

	held, err := env.store.Lock(t.Context(), ref, ownerA, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	raw := dynamoproto.Raw{S: map[string]string{}, N: map[string]string{}}

	for name, value := range env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta) {
		switch typed := value.(type) {
		case *types.AttributeValueMemberS:
			raw.S[name] = typed.Value
		case *types.AttributeValueMemberN:
			raw.N[name] = typed.Value
		}
	}

	require.Contains(t, raw.S, dynamoproto.AttrLockOwner)

	meta, err := dynamoproto.DecodeMeta(raw)
	require.NoError(t, err)
	assert.False(t, meta.HasVersion())
	assert.Empty(t, meta.Pending)
}

// headroom is the part of the limit that the adapter keeps free for the attributes of the item besides the ids.
const headroom = 1024

// TestStore_sizeEstimateIsNeverBelowTheRule: the adapter judges a set by an estimate; the fake applies the size rule of
// the service as its documentation gives it (written apart from the estimate). For lists around the boundary, in
// several shapes of id (ASCII, multi-byte, mixed lengths), a list that the adapter accepts is stored, and the estimate
// of what is stored is never below the size by the rule, which itself is within the limit.
func TestStore_sizeEstimateIsNeverBelowTheRule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		id   func(i int) string
		name string
	}{
		{name: "ascii ids of 20 bytes", id: func(i int) string { return fmt.Sprintf("m%019d", i) }},
		{name: "two-byte characters", id: func(i int) string { return fmt.Sprintf("é%d-é-é-é-é-é-é", i) }},
		{name: "three-byte characters", id: func(i int) string { return fmt.Sprintf("日本語%d日本語", i) }},
		{name: "ids of mixed length", id: func(i int) string { return strings.Repeat("x", 5+i%40) + fmt.Sprint(i) }},
		{name: "long ids", id: func(i int) string { return strings.Repeat("y", 900) + fmt.Sprint(i) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// the longest list whose estimate stays within the limit less the 1 KB that the adapter keeps free
			var ids []string

			size := dynamoproto.SetItemBytes(segSet, nil)

			for i := 0; ; i++ {
				id := tt.id(i)
				if size+len(id) > dynamoproto.MaxItemBytes-headroom {
					break
				}

				size += len(id)
				ids = append(ids, id)
			}

			for _, count := range []int{len(ids) - 1, len(ids), len(ids) + 1} {
				env := newUnit(t)

				_, err := env.writer(t, segments.WithMaxIDBytes(dynamoproto.MaxIDBytes)).Add(t.Context(), segSet,
					append(slices.Clone(ids), tt.id(len(ids)))[:count])
				if count > len(ids) {
					require.ErrorIs(t, err, dynamoproto.ErrSetTooLarge, "one id more than the estimate allows")

					continue
				}

				require.NoError(t, err)

				item := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKSet)
				stored := env.members(t, segSet)

				assert.Len(t, stored, count)
				assert.GreaterOrEqual(t, dynamoproto.SetItemBytes(segSet, stored), itemBytes(item))
				assert.LessOrEqual(t, itemBytes(item), itemLimit)
			}
		})
	}
}
