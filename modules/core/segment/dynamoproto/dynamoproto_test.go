package dynamoproto_test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

const (
	keyMembers = "members"
	keyVersion = "version"
	keyLayout  = "layout"
	keyMode    = "mode"
	keyPending = "pending"
	metaVerM3  = "m:3"
)

const (
	namePlain = "plain"
	nameEmpty = "empty"
)

// verTwo is the version text of a record at version two that has no time.
const verTwo = "m:2"

func TestKeys(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "s1#beta", dynamoproto.MetaPK("beta"))

	partition, err := dynamoproto.MemberPK("beta", "a#b#c")
	require.NoError(t, err)
	assert.Equal(t, "s1#beta#a#b#c", partition)

	id, ok := dynamoproto.IDOf("beta", partition)
	assert.True(t, ok)
	assert.Equal(t, "a#b#c", id)

	_, ok = dynamoproto.IDOf("beta", "s1#beta")
	assert.False(t, ok)

	_, ok = dynamoproto.IDOf("alpha", partition)
	assert.False(t, ok)

	_, err = dynamoproto.MemberPK("beta", "")
	require.ErrorIs(t, err, dynamoproto.ErrEmptyID)
}

func TestCheckID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		id      string
	}{
		{name: namePlain, id: "user-1"},
		{name: "hash", id: "a#b"},
		{name: "longest", id: strings.Repeat("a", dynamoproto.MaxIDBytes)},
		{name: nameEmpty, id: "", wantErr: dynamoproto.ErrEmptyID},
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

			require.ErrorIs(t, err, tt.wantErr)

			_, pkErr := dynamoproto.MemberPK("beta", tt.id)
			assert.ErrorIs(t, pkErr, tt.wantErr)
		})
	}
}

func TestCheckIndexedID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		id      string
	}{
		{name: namePlain, id: "user-1"},
		{name: "the sort key limit", id: strings.Repeat("a", dynamoproto.MaxIndexedIDBytes)},
		{
			name: "one over the sort key", id: strings.Repeat("a", dynamoproto.MaxIndexedIDBytes+1),
			wantErr: dynamoproto.ErrIDTooLong,
		},
		{
			name: "partition key limit is too long for the index", id: strings.Repeat("a", dynamoproto.MaxIDBytes),
			wantErr: dynamoproto.ErrIDTooLong,
		},
		{name: nameEmpty, id: "", wantErr: dynamoproto.ErrEmptyID},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := dynamoproto.CheckIndexedID(tt.id)
			if tt.wantErr == nil {
				assert.NoError(t, err)

				return
			}

			assert.ErrorIs(t, err, tt.wantErr)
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
		{name: namePlain, segment: "beta-users_2"},
		{name: nameEmpty, segment: "", wantErr: true},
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

func TestDecodeMeta(t *testing.T) {
	t.Parallel()

	updated := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		raw     dynamoproto.Raw
		name    string
		wantVer string
		want    dynamoproto.Meta
		wantErr bool
	}{
		{name: "empty item", raw: dynamoproto.Raw{}, want: dynamoproto.Meta{}},
		{
			name: "full",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "7", "updatedAt": "1796119200000", keyMembers: strconv.Itoa(42)},
				S: map[string]string{keyMode: "snapshot", keyPending: "c1"},
			},
			want: dynamoproto.Meta{
				Version: 7, UpdatedAt: updated, Members: 42, HasMembers: true, Mode: "snapshot", Pending: "c1",
			},
			wantVer: "m:7:2026-12-01T10:00:00Z",
		},
		{
			name: "with an epoch",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "2"}, S: map[string]string{"epoch": "epoch-a"},
			},
			want:    dynamoproto.Meta{Version: 2, Epoch: "epoch-a"},
			wantVer: verTwo,
		},
		{name: "an epoch of the wrong kind is no epoch",
			raw:  dynamoproto.Raw{N: map[string]string{keyVersion: "2", "epoch": "5"}},
			want: dynamoproto.Meta{Version: 2}, wantVer: verTwo},
		{name: "version only", raw: dynamoproto.Raw{N: map[string]string{keyVersion: "2"}},
			want: dynamoproto.Meta{Version: 2}, wantVer: verTwo},
		{name: "empty count", raw: dynamoproto.Raw{N: map[string]string{keyMembers: "0"}},
			want: dynamoproto.Meta{HasMembers: true}},
		{
			name: "layout",
			raw:  dynamoproto.Raw{S: map[string]string{keyLayout: "set"}},
			want: dynamoproto.Meta{Layout: "set"},
		},
		{name: "version as string", raw: dynamoproto.Raw{S: map[string]string{keyVersion: "7"}}, wantErr: true},
		{name: "negative version", raw: dynamoproto.Raw{N: map[string]string{keyVersion: "-1"}}, wantErr: true},
		{name: "fraction", raw: dynamoproto.Raw{N: map[string]string{keyVersion: "1.5"}}, wantErr: true},
		{name: "members as string", raw: dynamoproto.Raw{S: map[string]string{keyMembers: "4"}}, wantErr: true},
		// an informational attribute of the wrong type is ignored (read as absent) and named; version decides
		{name: "pending as a number", raw: dynamoproto.Raw{N: map[string]string{keyPending: "1"}},
			want: dynamoproto.Meta{Ignored: []string{keyPending}}},
		{name: "mode as a number", raw: dynamoproto.Raw{N: map[string]string{keyMode: "1"}},
			want: dynamoproto.Meta{Ignored: []string{keyMode}}},
		{name: "layout as a number", raw: dynamoproto.Raw{N: map[string]string{keyLayout: "1"}},
			want: dynamoproto.Meta{Ignored: []string{keyLayout}}},
		{
			name: "the version survives all three informational fields of the wrong type",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "7", keyMode: "1", keyLayout: "2", keyPending: "3"},
				S: map[string]string{},
			},
			want:    dynamoproto.Meta{Version: 7, Ignored: []string{keyMode, keyLayout, keyPending}},
			wantVer: "m:7",
		},
		{name: "time as string", raw: dynamoproto.Raw{S: map[string]string{"updatedAt": "x"}}, wantErr: true},
		{
			name: "format 1 with hints",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "3", dynamoproto.AttrFormat: "1", dynamoproto.AttrMaxIDBytes: "512"},
				S: map[string]string{dynamoproto.AttrNormalize: "trimLower", dynamoproto.AttrWriter: "v1.0.0"},
			},
			want: dynamoproto.Meta{
				Version: 3, Format: 1, MaxIDBytes: 512, HasMaxIDBytes: true, Normalize: "trimLower", Writer: "v1.0.0",
			},
			wantVer: metaVerM3,
		},
		{
			name: "wrong typed hints are ignored",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "3", dynamoproto.AttrNormalize: "1", dynamoproto.AttrWriter: "2"},
				S: map[string]string{dynamoproto.AttrMaxIDBytes: "512"},
			},
			want: dynamoproto.Meta{
				Version: 3,
				Ignored: []string{dynamoproto.AttrNormalize, dynamoproto.AttrWriter, dynamoproto.AttrMaxIDBytes},
			},
			wantVer: metaVerM3,
		},
		{
			name: "non-canonical maxIdBytes is ignored",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "3", dynamoproto.AttrMaxIDBytes: "0512"},
			},
			want:    dynamoproto.Meta{Version: 3, Ignored: []string{dynamoproto.AttrMaxIDBytes}},
			wantVer: metaVerM3,
		},
		{
			name: "empty maxIdBytes is ignored",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "3", dynamoproto.AttrMaxIDBytes: ""},
			},
			want:    dynamoproto.Meta{Version: 3, Ignored: []string{dynamoproto.AttrMaxIDBytes}},
			wantVer: metaVerM3,
		},
		{
			name: "non-digit maxIdBytes is ignored",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "3", dynamoproto.AttrMaxIDBytes: "12a"},
			},
			want:    dynamoproto.Meta{Version: 3, Ignored: []string{dynamoproto.AttrMaxIDBytes}},
			wantVer: metaVerM3,
		},
		{
			name: "overflowing maxIdBytes is ignored",
			raw: dynamoproto.Raw{
				N: map[string]string{keyVersion: "3", dynamoproto.AttrMaxIDBytes: "99999999999999999999999999"},
			},
			want:    dynamoproto.Meta{Version: 3, Ignored: []string{dynamoproto.AttrMaxIDBytes}},
			wantVer: metaVerM3,
		},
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

			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.want.Version != 0 || !tt.want.UpdatedAt.IsZero(), got.HasVersion())
			assert.Equal(t, dynamoproto.MetaFormat, got.EffectiveFormat())
			assert.Equal(t, "1", got.FormatLabel())

			if tt.wantVer != "" {
				assert.Equal(t, tt.wantVer, got.Token())
			}
		})
	}
}

func TestDecodeMeta_UnsupportedFormat(t *testing.T) {
	t.Parallel()

	const labelInvalid = "invalid"

	tests := []struct {
		name      string
		wantLabel string
		raw       dynamoproto.Raw
		wantMeta  dynamoproto.Meta
	}{
		{
			name: "format 2 without format 1 fields",
			raw: dynamoproto.Raw{
				N: map[string]string{dynamoproto.AttrFormat: "2"},
				S: map[string]string{keyVersion: "bad"},
			},
			wantMeta:  dynamoproto.Meta{Format: 2, FormatUnsupported: true},
			wantLabel: "2",
		},
		{
			name: "format as string 1 is unsupported",
			raw: dynamoproto.Raw{
				S: map[string]string{dynamoproto.AttrFormat: "1"},
			},
			wantMeta:  dynamoproto.Meta{FormatUnsupported: true},
			wantLabel: labelInvalid,
		},
		{
			name:      "format bad type is unsupported",
			raw:       dynamoproto.Raw{FormatBadType: true},
			wantMeta:  dynamoproto.Meta{FormatUnsupported: true},
			wantLabel: labelInvalid,
		},
		{
			name:      "format zero is unsupported",
			raw:       dynamoproto.Raw{N: map[string]string{dynamoproto.AttrFormat: "0"}},
			wantMeta:  dynamoproto.Meta{FormatUnsupported: true},
			wantLabel: labelInvalid,
		},
		{
			name:      "format fraction is unsupported",
			raw:       dynamoproto.Raw{N: map[string]string{dynamoproto.AttrFormat: "1.5"}},
			wantMeta:  dynamoproto.Meta{FormatUnsupported: true},
			wantLabel: labelInvalid,
		},
		{
			name:      "format leading zero is unsupported",
			raw:       dynamoproto.Raw{N: map[string]string{dynamoproto.AttrFormat: "01"}},
			wantMeta:  dynamoproto.Meta{FormatUnsupported: true},
			wantLabel: labelInvalid,
		},
		{
			name:      "format overflow is unsupported",
			raw:       dynamoproto.Raw{N: map[string]string{dynamoproto.AttrFormat: "99999999999999999999999999"}},
			wantMeta:  dynamoproto.Meta{FormatUnsupported: true},
			wantLabel: labelInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dynamoproto.DecodeMeta(tt.raw)
			require.ErrorIs(t, err, dynamoproto.ErrUnsupportedFormat)
			assert.Equal(t, tt.wantMeta, got)
			assert.Equal(t, tt.wantLabel, got.FormatLabel())
		})
	}
}

func TestExplicitVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     dynamoproto.Raw
		wantVer string
		wantOK  bool
	}{
		{name: "number", raw: dynamoproto.Raw{N: map[string]string{keyVersion: "9"}}, wantVer: "v:9", wantOK: true},
		{name: "string", raw: dynamoproto.Raw{S: map[string]string{keyVersion: "r2"}}, wantVer: "v:r2", wantOK: true},
		{name: "none", raw: dynamoproto.Raw{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			token, ok := dynamoproto.ExplicitVersion(tt.raw)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantVer, token)
		})
	}
}

func TestSetItemBytes(t *testing.T) {
	t.Parallel()

	assert.Equal(t, len("pk")+len("s1#beta")+len("sk")+len("set")+len("ids")+len("ab")+len("cde"),
		dynamoproto.SetItemBytes("beta", []string{"ab", "cde"}))
	assert.Equal(t, 400*1024, dynamoproto.MaxItemBytes)
	assert.Error(t, dynamoproto.ErrSetTooLarge)
}
