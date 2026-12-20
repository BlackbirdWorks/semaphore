//go:build !docker

package dynamodbstore_test

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// TestWriter_callThatWritesNothingLeavesTheTable: a call that is refused before its first write, a dry run, and a call
// that has nothing to change take the lock, and the release then leaves no item behind for a segment that had no
// record: the table is as it was.
// han is three characters of the Han script (three bytes each), spelled as escapes.
const han = "\u65e5\u672c\u8a9e"

func TestWriter_callThatWritesNothingLeavesTheTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		call      func(t *testing.T, env *unit) error
		name      string
		wantItems int
	}{
		{
			name: "a refused Set",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(instantCtx(t), segSet, idsOfLen(0, 40000))

				return wrapErr("set", err)
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantItems: 0,
		},
		{
			name: "a refused Add",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Add(instantCtx(t), segSet, idsOfLen(0, 40000))

				return wrapErr("add", err)
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantItems: 0,
		},
		{
			name: "a dry run",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(instantCtx(t), segSet, idsOfLen(0, 10), segments.WithDryRun())

				return wrapErr("set", err)
			},
			wantItems: 0,
		},
		{
			name: "a Remove of members that are not there",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Remove(instantCtx(t), segKeys, []string{"nobody"})

				return wrapErr("remove", err)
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
		wantOwner string
		wantItems int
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

				_, err := env.store.WriteMeta(
					instantCtx(t),
					env.leased(t),
					redisproto.MetaKey("", segSet),
					&store.MetaWrite{
						UpdatedAt: time.Unix(1, 0).UTC(), Layout: store.LayoutSet, Mode: modeSnapshot,
					},
				)
				require.NoError(t, err)
			},
			wantItems: 1,
		},
		{
			name: "a pending mark stays",
			prepare: func(t *testing.T, env *unit) {
				t.Helper()

				_, err := env.store.SetPending(
					instantCtx(t),
					env.leased(t),
					redisproto.MetaKey("", segSet),
					"change-1",
				)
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

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			require.NoError(t, env.store.Unlock(instantCtx(t), ref, ownerA))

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
		{name: "the update fails", failOp: opUpdate, want: "UpdateItem unlock"},
		{name: "the delete fails", failOp: "DeleteItem", want: "DeleteItem unlock"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := &store.Ref{Name: segSet, Layout: store.LayoutSet, Key: segSet}

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			env.fake.before = func(op string, _ int) error {
				if op == tt.failOp {
					return errInjected
				}

				return nil
			}

			err = env.store.Unlock(instantCtx(t), ref, ownerA)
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

	held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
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
		{name: "three-byte characters", id: func(i int) string { return fmt.Sprintf(han+"%d"+han, i) }},
		{name: "ids of mixed length", id: func(i int) string { return strings.Repeat("x", 5+i%40) + strconv.Itoa(i) }},
		{name: "long ids", id: func(i int) string { return strings.Repeat("y", 900) + strconv.Itoa(i) }},
		{name: "ids of 36 bytes", id: func(i int) string { return fmt.Sprintf("%036d", i) }},
		{name: "ids of 1,000 bytes", id: func(i int) string { return fmt.Sprintf("%01000d", i) }},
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

				_, err := env.writer(t, segments.WithMaxIDBytes(dynamoproto.MaxIDBytes)).Add(instantCtx(t), segSet,
					append(slices.Clone(ids), tt.id(len(ids)))[:count])
				if count > len(ids) {
					require.ErrorIs(t, err, dynamoproto.ErrSetTooLarge, "one id more than the estimate allows")

					continue
				}

				require.NoError(t, err)

				item := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKSet)
				stored := env.members(t, segSet)

				// the rule of the fake counts every attribute of the item: this is all that the adapter writes on it
				assert.ElementsMatch(
					t,
					[]string{dynamoproto.AttrPK, dynamoproto.AttrSK, dynamoproto.AttrIDs},
					slices.Collect(maps.Keys(item)),
				)

				assert.Len(t, stored, count)
				assert.GreaterOrEqual(t, dynamoproto.SetItemBytes(segSet, stored), itemBytes(item))
				assert.LessOrEqual(t, itemBytes(item), itemLimit)
			}
		})
	}
}

// setItemOf is the set item as the adapter writes it (its attributes are checked against the stored item in
// [TestStore_sizeEstimateIsNeverBelowTheRule]).
func setItemOf(segment string, ids []string) attrs {
	return attrs{
		dynamoproto.AttrPK:  str(dynamoproto.MetaPK(segment)),
		dynamoproto.AttrSK:  str(dynamoproto.SKSet),
		dynamoproto.AttrIDs: &types.AttributeValueMemberSS{Value: ids},
	}
}

// TestStore_sizeEstimateAtTheLimit: for items that sit at the limit by the rule of the fake (the whole item: every
// attribute name and value), or one byte below it, the estimate of the adapter is not below the rule and exceeds it by
// no more than the documented headroom. The segment has the longest name or a short one; the ids are of 1, 36 and
// 1,000 bytes, or multi-byte. The last id of each item is cut to the byte, so the item is exactly at the limit (or one
// below it).
func TestStore_sizeEstimateAtTheLimit(t *testing.T) {
	t.Parallel()

	const (
		fillBytes = 1000 // size of a filler id
		fillUntil = 1500 // the last id fills what is left when it is at most this
	)

	numbered := func(count int, width int) []string {
		out := make([]string, count)
		for i := range count {
			out[i] = fmt.Sprintf("a%0*d", width-1, i)
		}

		return out
	}

	tests := []struct {
		name    string
		segment string
		head    []string
	}{
		{name: "ids of 1 byte", segment: segSet, head: strings.Split("0123456789abcdefghijklmnopqrstuvwxyz", "")},
		{name: "ids of 36 bytes", segment: segSet, head: numbered(100, 36)},
		{name: "ids of 1,000 bytes", segment: segSet, head: numbered(20, fillBytes)},
		{name: "multi-byte ids", segment: segSet, head: []string{han + "1", "é2", han + han + "3", "ééé4"}},
		{
			name: "the longest segment name", segment: strings.Repeat("n", dynamoproto.MaxNameLen),
			head: numbered(10, 36),
		},
	}

	for _, tt := range tests {
		for _, below := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s, %d below the limit", tt.name, below), func(t *testing.T) {
				t.Parallel()

				ids := slices.Clone(tt.head)
				remaining := itemLimit - itemBytes(setItemOf(tt.segment, ids))

				for filler := 0; remaining > fillUntil; filler++ {
					ids = append(ids, fmt.Sprintf("f%0*d", fillBytes-1, filler))
					remaining -= fillBytes
				}

				ids = append(ids, "z"+strings.Repeat("z", remaining-below-1))

				rule := itemBytes(setItemOf(tt.segment, ids))
				require.Equal(t, itemLimit-below, rule, "the item sits at the limit by the rule")

				estimate := dynamoproto.SetItemBytes(tt.segment, ids)

				assert.GreaterOrEqual(t, estimate, rule)
				assert.LessOrEqual(t, estimate-rule, headroom)
			})
		}
	}
}
