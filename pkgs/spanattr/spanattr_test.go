package spanattr_test

import (
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"

	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

const (
	hdrTenant = "x-tenant-id"
	hdrA      = "x-a"
	hdrCookie = "Cookie"
	valAcme   = "acme"
	keyTeam   = "team"
	keyHdrA   = "X-A"
)

// span records what is set on it.
type span struct{ attrs []attribute.KeyValue }

func (s *span) SetAttributes(kv ...attribute.KeyValue) { s.attrs = append(s.attrs, kv...) }

func TestCheckHeader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		header  string
	}{
		{name: "plain", header: hdrTenant},
		{name: "mixed case", header: "X-Client-Name"},
		{name: "token characters", header: "x_a.b~c!d"},
		{name: "authorization", header: "authorization", wantErr: spanattr.ErrRefusedHeader},
		{name: "authorization in mixed case", header: "AuthoriZation", wantErr: spanattr.ErrRefusedHeader},
		{name: "proxy authorization", header: "Proxy-Authorization", wantErr: spanattr.ErrRefusedHeader},
		{name: "cookie", header: "COOKIE", wantErr: spanattr.ErrRefusedHeader},
		{name: "set cookie", header: "Set-Cookie", wantErr: spanattr.ErrRefusedHeader},
		{name: "api key", header: "X-API-Key", wantErr: spanattr.ErrRefusedHeader},
		{name: "empty", header: "", wantErr: spanattr.ErrInvalidHeader},
		{name: "wildcard", header: "*", wantErr: spanattr.ErrInvalidHeader},
		{name: "wildcard prefix", header: "x-*", wantErr: spanattr.ErrInvalidHeader},
		{name: "space", header: "x tenant", wantErr: spanattr.ErrInvalidHeader},
		{name: "colon", header: "x:tenant", wantErr: spanattr.ErrInvalidHeader},
		{name: "not ASCII", header: "x-é", wantErr: spanattr.ErrInvalidHeader},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := spanattr.CheckHeader(tt.header)
			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestCheckKey(t *testing.T) {
	t.Parallel()

	require.NoError(t, spanattr.CheckKey(keyTeam))
	require.NoError(t, spanattr.CheckKey("with space.and-dots"))
	require.ErrorIs(t, spanattr.CheckKey(""), spanattr.ErrInvalidKey)
}

func TestListsCheck(t *testing.T) {
	t.Parallel()

	var none *spanattr.AttributeLists

	require.NoError(t, none.Check())
	require.NoError(t, (&spanattr.AttributeLists{RequestHeaders: []string{hdrA}, FlagMetadata: []string{"k"}}).Check())

	err := (&spanattr.AttributeLists{
		RequestHeaders: []string{hdrA, hdrCookie, "*"}, FlagMetadata: []string{"ok", ""},
	}).Check()
	require.ErrorIs(t, err, spanattr.ErrRefusedHeader)
	require.ErrorIs(t, err, spanattr.ErrInvalidHeader)
	require.ErrorIs(t, err, spanattr.ErrInvalidKey)
	assert.Contains(t, err.Error(), `requestHeaders[1] hdrCookie`)
	assert.Contains(t, err.Error(), `requestHeaders[2] "*"`)
	assert.Contains(t, err.Error(), `flagMetadata[1] ""`)
}

func TestIsEmpty(t *testing.T) {
	t.Parallel()

	var none *spanattr.AttributeLists

	assert.True(t, none.IsEmpty())
	assert.True(t, (&spanattr.AttributeLists{}).IsEmpty())
	assert.False(t, (&spanattr.AttributeLists{FlagMetadata: []string{"k"}}).IsEmpty())
	assert.False(t, (&spanattr.AttributeLists{RequestHeaders: []string{hdrA}}).IsEmpty())
}

func TestResolveNothing(t *testing.T) {
	t.Parallel()

	assert.Nil(t, spanattr.Resolve(nil, nil))
	assert.Nil(t, spanattr.Resolve(&spanattr.AttributeLists{}, &spanattr.AttributeLists{}))
	// entries that are refused are left out: nothing is left
	assert.Nil(t, spanattr.Resolve(
		&spanattr.AttributeLists{RequestHeaders: []string{"cookie"}, FlagMetadata: []string{""}}, nil))
}

func TestRecord(t *testing.T) {
	t.Parallel()

	header := http.Header{
		"X-Tenant-Id": {valAcme},
		"X-Multi":     {"a", "b"},
		hdrCookie:     {"session=secret"},
	}

	tests := []struct {
		base     *spanattr.AttributeLists
		extra    *spanattr.AttributeLists
		metadata map[string]any
		name     string
		want     []attribute.KeyValue
	}{
		{name: "nothing configured", want: nil, metadata: map[string]any{keyTeam: "x"}},
		{
			name: "header present",
			base: &spanattr.AttributeLists{RequestHeaders: []string{hdrTenant}},
			want: []attribute.KeyValue{attribute.StringSlice("http.request.header.x-tenant-id", []string{valAcme})},
		},
		{
			name: "name in mixed case, attribute in lower case",
			base: &spanattr.AttributeLists{RequestHeaders: []string{"X-TENANT-Id"}},
			want: []attribute.KeyValue{attribute.StringSlice("http.request.header.x-tenant-id", []string{valAcme})},
		},
		{
			name: "multi valued header",
			base: &spanattr.AttributeLists{RequestHeaders: []string{"x-multi"}},
			want: []attribute.KeyValue{attribute.StringSlice("http.request.header.x-multi", []string{"a", "b"})},
		},
		{
			name: "absent header adds nothing",
			base: &spanattr.AttributeLists{RequestHeaders: []string{"x-absent"}, FlagMetadata: []string{"absent"}},
			want: nil,
		},
		{
			name: "a flag adds to the bootstrap and duplicates collapse",
			base: &spanattr.AttributeLists{RequestHeaders: []string{hdrTenant}, FlagMetadata: []string{keyTeam}},
			extra: &spanattr.AttributeLists{
				RequestHeaders: []string{"X-Multi", "X-TENANT-ID"}, FlagMetadata: []string{"owner", keyTeam},
			},
			metadata: map[string]any{keyTeam: "core", "owner": "me"},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{valAcme}),
				attribute.StringSlice("http.request.header.x-multi", []string{"a", "b"}),
				attribute.String("flagEvaluation.metadata.team", "core"),
				attribute.String("flagEvaluation.metadata.owner", "me"),
			},
		},
		{
			name: "only a flag configures",
			extra: &spanattr.AttributeLists{
				RequestHeaders: []string{hdrTenant}, FlagMetadata: []string{"n"},
			},
			metadata: map[string]any{"n": 1},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{valAcme}),
				attribute.Int("flagEvaluation.metadata.n", 1),
			},
		},
		{
			name: "a refused header is never recorded",
			base: &spanattr.AttributeLists{RequestHeaders: []string{hdrCookie, hdrTenant}},
			want: []attribute.KeyValue{attribute.StringSlice("http.request.header.x-tenant-id", []string{valAcme})},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := &span{}
			spanattr.Resolve(tt.base, tt.extra).Record(got, header, tt.metadata)
			assert.Equal(t, tt.want, got.attrs)
		})
	}
}

func TestRecordMetadataKinds(t *testing.T) {
	t.Parallel()

	keys := []string{
		"str", "yes", "int", "int8", "int16", "int32", "int64", "u8", "u16", "u32", "uint", "u64", "u64big",
		"f32", "f64", "nan", "inf", "map", "list", "nil", "other",
	}
	metadata := map[string]any{
		"str": "s", "yes": true, "int": 1, "int8": int8(2), "int16": int16(3), "int32": int32(4), "int64": int64(5),
		"u8": uint8(6), "u16": uint16(7), "u32": uint32(8), "uint": uint(9), "u64": uint64(10),
		"u64big": uint64(math.MaxUint64), "f32": float32(1.5), "f64": 2.5, "nan": math.NaN(), "inf": math.Inf(1),
		"map": map[string]any{"a": 1}, "list": []any{1}, "nil": nil, "other": struct{}{},
	}

	got := &span{}
	spanattr.Resolve(&spanattr.AttributeLists{FlagMetadata: keys}, nil).Record(got, nil, metadata)

	want := []attribute.KeyValue{
		attribute.String("flagEvaluation.metadata.str", "s"),
		attribute.Bool("flagEvaluation.metadata.yes", true),
		attribute.Int("flagEvaluation.metadata.int", 1),
		attribute.Int64("flagEvaluation.metadata.int8", 2),
		attribute.Int64("flagEvaluation.metadata.int16", 3),
		attribute.Int64("flagEvaluation.metadata.int32", 4),
		attribute.Int64("flagEvaluation.metadata.int64", 5),
		attribute.Int64("flagEvaluation.metadata.u8", 6),
		attribute.Int64("flagEvaluation.metadata.u16", 7),
		attribute.Int64("flagEvaluation.metadata.u32", 8),
		attribute.Int64("flagEvaluation.metadata.uint", 9),
		attribute.Int64("flagEvaluation.metadata.u64", 10),
		attribute.String("flagEvaluation.metadata.u64big", "18446744073709551615"),
		attribute.Float64("flagEvaluation.metadata.f32", 1.5),
		attribute.Float64("flagEvaluation.metadata.f64", 2.5),
	}
	assert.Equal(t, want, got.attrs)
}

func TestValuesAreCapped(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", spanattr.MaxValueBytes+100)
	// a character of two bytes that straddles the cap: it is cut before it, never inside it
	straddle := strings.Repeat("a", spanattr.MaxValueBytes-1) + "é" + "tail"
	invalid := "ok\xffok"
	many := make([]string, spanattr.MaxHeaderValues+5)

	for i := range many {
		many[i] = "v"
	}

	header := http.Header{"X-Long": {long}, "X-Straddle": {straddle}, "X-Invalid": {invalid}, "X-Many": many}
	set := spanattr.Resolve(&spanattr.AttributeLists{
		RequestHeaders: []string{"x-long", "x-straddle", "x-invalid", "x-many"},
		FlagMetadata:   []string{"long", "straddle"},
	}, nil)

	got := &span{}
	set.Record(got, header, map[string]any{"long": long, "straddle": straddle})

	require.Len(t, got.attrs, 6)
	assert.Equal(t, strings.Repeat("a", spanattr.MaxValueBytes), got.attrs[0].Value.AsStringSlice()[0])
	assert.Equal(t, strings.Repeat("a", spanattr.MaxValueBytes-1), got.attrs[1].Value.AsStringSlice()[0])
	assert.Equal(t, "ok�ok", got.attrs[2].Value.AsStringSlice()[0])
	assert.Len(t, got.attrs[3].Value.AsStringSlice(), spanattr.MaxHeaderValues)
	assert.Equal(t, strings.Repeat("a", spanattr.MaxValueBytes), got.attrs[4].Value.AsString())
	assert.Equal(t, strings.Repeat("a", spanattr.MaxValueBytes-1), got.attrs[5].Value.AsString())
}

func TestRecordHeaders(t *testing.T) {
	t.Parallel()

	var none *spanattr.Set

	got := &span{}
	none.RecordHeaders(got, http.Header{keyHdrA: {"1"}})
	none.Record(got, http.Header{keyHdrA: {"1"}}, nil)
	assert.Empty(t, got.attrs, "a nil set adds nothing")

	set := spanattr.Resolve(
		&spanattr.AttributeLists{RequestHeaders: []string{hdrA, "x-b"}, FlagMetadata: []string{"k"}}, nil)
	set.RecordHeaders(got, http.Header{keyHdrA: {"1"}})
	assert.Equal(t, []attribute.KeyValue{attribute.StringSlice("http.request.header.x-a", []string{"1"})}, got.attrs)

	// the metadata keys do not apply to a span that answers many flags
	only := spanattr.Resolve(&spanattr.AttributeLists{FlagMetadata: []string{"k"}}, nil)
	only.RecordHeaders(got, http.Header{keyHdrA: {"1"}})
	assert.Len(t, got.attrs, 1)
}
