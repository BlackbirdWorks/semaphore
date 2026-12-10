package dynamoproto_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

func TestKeys(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "s1#beta", dynamoproto.MetaPK("beta"))
	assert.Equal(t, "s1#beta#g0", dynamoproto.MemberPK("beta", 0))
	assert.Equal(t, "s1#beta#g12", dynamoproto.MemberPK("beta", 12))

	sk, err := dynamoproto.MemberSK("a#b#c")
	require.NoError(t, err)
	assert.Equal(t, "m#a#b#c", sk)

	id, ok := dynamoproto.IDOf(sk)
	assert.True(t, ok)
	assert.Equal(t, "a#b#c", id)

	_, ok = dynamoproto.IDOf("meta")
	assert.False(t, ok)
}

func TestCheckID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		id      string
	}{
		{name: "plain", id: "user-1"},
		{name: "hash", id: "a#b"},
		{name: "longest", id: strings.Repeat("a", dynamoproto.MaxIDBytes)},
		{name: "empty", id: "", wantErr: dynamoproto.ErrEmptyID},
		{name: "not utf8", id: "\xff\xfe", wantErr: dynamoproto.ErrNotUTF8},
		{name: "too long", id: strings.Repeat("a", dynamoproto.MaxIDBytes+1), wantErr: dynamoproto.ErrIDTooLong},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := dynamoproto.CheckID(tt.id)
			if tt.wantErr == nil {
				assert.NoError(t, err)

				return
			}

			assert.ErrorIs(t, err, tt.wantErr)

			_, skErr := dynamoproto.MemberSK(tt.id)
			assert.ErrorIs(t, skErr, tt.wantErr)
		})
	}
}

func TestCheckName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		segment string
		wantErr bool
	}{
		{name: "plain", segment: "beta-users_2"},
		{name: "empty", segment: "", wantErr: true},
		{name: "hash", segment: "a#b", wantErr: true},
		{name: "upper", segment: "Beta", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := dynamoproto.CheckName(tt.segment)
			if tt.wantErr {
				assert.ErrorIs(t, err, dynamoproto.ErrBadName)

				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestGenerationTTL(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	assert.Equal(t, now.Add(24*time.Hour).Unix(), dynamoproto.GenerationTTL(now))
}

func TestDecodeMeta(t *testing.T) {
	t.Parallel()

	updated := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		raw       dynamoproto.Raw
		want      dynamoproto.Meta
		wantToken string
		wantErr   bool
	}{
		{name: "empty item", raw: dynamoproto.Raw{}, want: dynamoproto.Meta{}},
		{
			name: "full",
			raw: dynamoproto.Raw{
				N: map[string]string{"version": "7", "updatedAt": "1796119200000", "members": "42", "gen": "3"},
				S: map[string]string{"mode": "snapshot", "pending": "c1"},
			},
			want: dynamoproto.Meta{
				Version: 7, UpdatedAt: updated, Members: 42, HasMembers: true, Gen: 3, Mode: "snapshot", Pending: "c1",
			},
			wantToken: "m:7:2026-12-01T10:00:00Z",
		},
		{name: "version only", raw: dynamoproto.Raw{N: map[string]string{"version": "2"}},
			want: dynamoproto.Meta{Version: 2}, wantToken: "m:2"},
		{name: "empty count", raw: dynamoproto.Raw{N: map[string]string{"members": "0"}},
			want: dynamoproto.Meta{HasMembers: true}},
		{
			name: "set layout",
			raw: dynamoproto.Raw{
				N: map[string]string{"shards": "4"}, S: map[string]string{"layout": "set"},
			},
			want: dynamoproto.Meta{Shards: 4, Layout: "set"},
		},
		{name: "bad shards", raw: dynamoproto.Raw{N: map[string]string{"shards": "x"}}, wantErr: true},
		{name: "version as string", raw: dynamoproto.Raw{S: map[string]string{"version": "7"}}, wantErr: true},
		{name: "negative gen", raw: dynamoproto.Raw{N: map[string]string{"gen": "-1"}}, wantErr: true},
		{name: "fraction", raw: dynamoproto.Raw{N: map[string]string{"version": "1.5"}}, wantErr: true},
		{name: "members as string", raw: dynamoproto.Raw{S: map[string]string{"members": "4"}}, wantErr: true},
		{name: "time as string", raw: dynamoproto.Raw{S: map[string]string{"updatedAt": "x"}}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dynamoproto.DecodeMeta(tt.raw)
			if tt.wantErr {
				assert.ErrorIs(t, err, dynamoproto.ErrBadMeta)

				return
			}

			require.NoError(t, err)

			want := tt.want
			if want.Shards == 0 {
				want.Shards = 1
			}

			assert.Equal(t, want, got)
			assert.Equal(t, tt.want.Version != 0 || !tt.want.UpdatedAt.IsZero(), got.HasVersion())

			if tt.wantToken != "" {
				assert.Equal(t, tt.wantToken, got.Token())
			}
		})
	}
}

func TestExplicitVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		raw       dynamoproto.Raw
		wantToken string
		wantOK    bool
	}{
		{name: "number", raw: dynamoproto.Raw{N: map[string]string{"version": "9"}}, wantToken: "v:9", wantOK: true},
		{name: "string", raw: dynamoproto.Raw{S: map[string]string{"version": "r2"}}, wantToken: "v:r2", wantOK: true},
		{name: "none", raw: dynamoproto.Raw{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			token, ok := dynamoproto.ExplicitVersion(tt.raw)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantToken, token)
		})
	}
}

func TestShard(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "set#0", dynamoproto.ShardSK(0))
	assert.Equal(t, "set#17", dynamoproto.ShardSK(17))

	for _, shards := range []int{-1, 0, 1} {
		assert.Equal(t, 0, dynamoproto.Shard("anyone", shards))
	}

	// the hash is part of the table model: a writer and a reader must agree on it
	assert.Equal(t, 4, dynamoproto.Shard("user-1", 8))
	assert.Equal(t, dynamoproto.Shard("user-1", 8), dynamoproto.Shard("user-1", 8))

	seen := map[int]bool{}

	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"} {
		got := dynamoproto.Shard(id, 4)
		assert.GreaterOrEqual(t, got, 0)
		assert.Less(t, got, 4)

		seen[got] = true
	}

	assert.Greater(t, len(seen), 1)
}
