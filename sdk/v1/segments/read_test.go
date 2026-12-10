package segments_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func TestWriter_Contains(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare    func(mem *segmentstest.Memory)
		wantErr    error
		name       string
		segment    string
		seed       []string
		ids        []string
		opts       []segments.Option
		want       []bool
		wantLookup []string
	}{
		{
			name: "one round trip, answers in the order of the ids", segment: segVIP, seed: []string{"a", "c"},
			ids: []string{"c", "b", "a"}, want: []bool{true, false, true}, wantLookup: []string{containsVIP},
		},
		{
			name: "member keys too", segment: segCats, seed: []string{"a"}, ids: []string{"a", "b"},
			want: []bool{true, false}, wantLookup: []string{"CONTAINS cats"},
		},
		{
			name: "ids are normalised as the relay does", segment: segVIP, seed: []string{"a"},
			ids: []string{spacedA, tooLong, "\xff", "", newlineID}, opts: []segments.Option{
				segments.WithNormalize(resolver.NormalizeTrimLower), segments.WithMaxIDBytes(4),
			},
			want: []bool{true, false, false, false, false}, wantLookup: []string{containsVIP},
		},
		{name: "no id asks nothing", segment: segVIP, want: []bool{}},
		{
			name: "only ids that cannot be members asks nothing", segment: segVIP, ids: []string{"\xff", tooLong},
			opts: []segments.Option{segments.WithNormalize(resolver.NormalizeTrimLower), segments.WithMaxIDBytes(4)},
			want: []bool{false, false},
		},
		{
			name: "an id that the relay looks up is found even when a write would reject it", segment: segVIP,
			seed: []string{newlineID, ""}, ids: []string{newlineID, "", " A\nB "}, want: []bool{true, true, true},
			opts:       []segments.Option{segments.WithNormalize(resolver.NormalizeTrimLower)},
			wantLookup: []string{containsVIP},
		},
		{
			name: "member keys: an id with a newline is looked up, the bare prefix is not", segment: segCats,
			seed: []string{newlineID}, ids: []string{newlineID, ""}, want: []bool{true, false},
			wantLookup: []string{"CONTAINS cats"},
		},
		{
			name: "a store that fails", segment: segVIP, ids: []string{"a"}, wantErr: segmentstest.ErrInjected,
			prepare: func(mem *segmentstest.Memory) { mem.Fail("CONTAINS", 1) }, wantLookup: []string{containsVIP},
		},
		{name: "an unknown segment", segment: segNope, ids: []string{"a"}, wantErr: segments.ErrUnknownSegment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(tt.segment), tt.seed...)

			if tt.prepare != nil {
				tt.prepare(mem)
			}

			got, err := newWriter(t, mem, tt.opts...).Contains(t.Context(), tt.segment, tt.ids...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}

			assert.Equal(t, nonNil(tt.wantLookup), nonNil(mem.Calls()))
		})
	}
}

func TestWriter_Members(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		segment   string
		seed      []string
		wantIDs   []string
		stopAfter int
		fail      bool
	}{
		{name: "a set", segment: segVIP, seed: []string{"b", "a", "c"}, wantIDs: []string{"a", "b", "c"}},
		{name: "member keys", segment: segCats, seed: []string{"b", "a"}, wantIDs: []string{"a", "b"}},
		{
			name:      "break stops the scan",
			segment:   segVIP,
			seed:      []string{"a", "b", "c"},
			stopAfter: 2,
			wantIDs:   []string{"a", "b"},
		},
		{name: "a failing scan ends with its error", segment: segVIP, fail: true, wantErr: segmentstest.ErrInjected},
		{name: "an unknown segment", segment: segNope, wantErr: segments.ErrUnknownSegment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(tt.segment), tt.seed...)

			if tt.fail {
				mem.Fail("SCAN", 1)
			}

			var (
				got     []string
				gotErr  error
				visited int
			)

			for id, err := range newWriter(t, mem).Members(t.Context(), tt.segment) {
				if err != nil {
					gotErr = err

					break
				}

				got = append(got, id)
				visited++

				if visited == tt.stopAfter {
					break
				}
			}

			assert.Equal(t, nonNil(tt.wantIDs), nonNil(got))

			if tt.wantErr != nil {
				require.ErrorIs(t, gotErr, tt.wantErr)
			} else {
				require.NoError(t, gotErr)
			}
		})
	}
}

func TestWriter_Stat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare func(mem *segmentstest.Memory)
		wantErr error
		name    string
		segment string
		seed    []string
		want    segments.Stats
	}{
		{name: "an empty segment", segment: segVIP, want: segments.Stats{}},
		{
			name: "members, version and metadata", segment: segVIP, seed: []string{"a", "b"},
			prepare: func(mem *segmentstest.Memory) {
				_ = mem.Announce(context.Background(), vipVersion, "v1")
				_, _ = mem.WriteMeta(context.Background(), vipMeta, &store.MetaWrite{
					UpdatedAt: time.Date(
						2026,
						12,
						9,
						10,
						0,
						0,
						0,
						time.UTC,
					),
					Layout:     layoutSet,
					Mode:       modeSnapshot,
					Members:    2,
					HasMembers: true,
				})
			},
			want: segments.Stats{
				Count:      2,
				Version:    "v1",
				HasVersion: true,
				Meta: &segments.Meta{
					Version:    1,
					Members:    2,
					HasMembers: true,
					Layout:     "set",
					Mode:       "snapshot",
					UpdatedAt:  time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC),
				},
			},
		},
		{
			name: "count fails", segment: segVIP, wantErr: segmentstest.ErrInjected,
			prepare: func(mem *segmentstest.Memory) { mem.Fail("COUNT", 1) },
		},
		{
			name: "version fails", segment: segVIP, wantErr: segmentstest.ErrInjected,
			prepare: func(mem *segmentstest.Memory) { mem.Fail("VALUE", 1) },
		},
		{
			name: "metadata fails", segment: segVIP, wantErr: segmentstest.ErrInjected,
			prepare: func(mem *segmentstest.Memory) { mem.Fail("META", 1) },
		},
		{name: "unknown", segment: segNope, wantErr: segments.ErrUnknownSegment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(tt.segment), tt.seed...)

			if tt.prepare != nil {
				tt.prepare(mem)
			}

			got, err := newWriter(t, mem).Stat(t.Context(), tt.segment)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, *got)
		})
	}
}

func TestReadMeta(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare   func(mem *segmentstest.Memory)
		wantErr   error
		name      string
		wantFound bool
	}{
		{name: "none yet"},
		{
			name: "written", wantFound: true,
			prepare: func(mem *segmentstest.Memory) {
				_, _ = mem.WriteMeta(context.Background(), vipMeta, &store.MetaWrite{
					UpdatedAt: time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC), Layout: layoutSet, Mode: modeSnapshot,
					Members: 7, HasMembers: true,
				})
			},
		},
		{
			name: "a store that fails", wantErr: segmentstest.ErrInjected,
			prepare: func(mem *segmentstest.Memory) { mem.Fail("META", 1) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.prepare != nil {
				tt.prepare(mem)
			}

			meta, found, err := segments.ReadMeta(t.Context(), mem, segments.MetaKey("", segVIP))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantFound, found)

			if tt.wantFound && tt.wantErr == nil {
				assert.Equal(t, int64(7), meta.Members)
			}
		})
	}
}
