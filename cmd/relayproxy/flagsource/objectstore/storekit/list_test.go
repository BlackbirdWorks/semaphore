package storekit_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

func TestCheckNextToken(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		requested string
		next      string
		wantLoop  bool
	}{
		{name: "a new token", requested: "a", next: "b"},
		{name: "the first page gives a token", next: "b"},
		{name: "the token comes back", requested: "a", next: "a", wantLoop: true},
		{name: "no token for more pages", requested: "a", wantLoop: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckNextToken(tt.requested, tt.next)
			if !tt.wantLoop {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, storekit.ErrListLoop)
		})
	}
}

func TestValidListPrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		conn   string
		prefix string
		want   bool
	}{
		{name: "a folder", prefix: "sets/", want: true},
		{name: "empty", want: true},
		{name: "part of a name", conn: "a/b", prefix: "se", want: true},
		{name: "absolute", prefix: "/sets/"},
		{name: "control character", prefix: "sets/\n"},
		{name: "backslash", prefix: `sets\x`},
		{name: "too long", conn: "a", prefix: strings.Repeat("x", storekit.MaxCloudKeyBytes)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.ValidListPrefix(tt.conn, tt.prefix))
		})
	}
}

func TestCloudListPrefixAndRelativeName(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "sets/", storekit.CloudListPrefix("", "sets/"))
	assert.Equal(t, "a/b/sets/", storekit.CloudListPrefix("a/b", "sets/"))
	assert.Equal(t, "a/b/sets/", storekit.CloudListPrefix("a/b/", "sets/"))

	tests := []struct {
		name    string
		conn    string
		object  string
		wantKey string
		wantOK  bool
	}{
		{name: "no connection prefix", object: listPrefix + "a.yaml", wantKey: listPrefix + "a.yaml", wantOK: true},
		{name: "below the prefix", conn: "a", object: "a/sets/a.yaml", wantKey: "sets/a.yaml", wantOK: true},
		{name: "a sibling folder", conn: "a", object: "ab/sets/a.yaml"},
		{name: "a folder placeholder", conn: "a", object: "a/sets/"},
		{name: "a control character", object: "sets/\n.yaml"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key, ok := storekit.RelativeName(tt.conn, tt.object)
			assert.Equal(t, tt.wantOK, ok)

			if ok {
				assert.Equal(t, tt.wantKey, key)
			}
		})
	}
}

func TestPageSize32(t *testing.T) {
	t.Parallel()

	assert.EqualValues(t, objectstore.MaxPage, storekit.PageSize32(0))
	assert.EqualValues(t, 7, storekit.PageSize32(7))
	assert.EqualValues(t, objectstore.MaxPage, storekit.PageSize32(1<<40))
}
