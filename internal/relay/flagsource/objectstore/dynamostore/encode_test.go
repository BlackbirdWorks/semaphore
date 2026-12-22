package dynamostore_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

// typedItem is the item of a flag whose definition is the given typed attributes.
func typedItem(flag, definition string) string {
	return `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#` + flag + `"},"flag":{"S":"` + flag + `"},` +
		`"def":{"M":` + definition + `},"upd":{"N":"` + at(updBase) + `"}}`
}

func nested(depth int) string {
	return strings.Repeat(`{"L":[`, depth) + `{"S":"x"}` + strings.Repeat(`]}`, depth)
}

// The definition keeps what JSON can hold, with the number as DynamoDB sent it; a set is a sorted array, a name is in
// order, and binary or a list nested too deep leaves the flag out of the file.
func TestStore_Get_Types(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		definition string
		wantBody   string
	}{
		{
			name:     "every type",
			wantBody: `{"a":{"b":true,"l":[1,"x",null],"m":{"k":"v"},"n":1.50,"ns":[1,2],"s":"t","ss":["a","b"],"z":null}}`,
			definition: `{"s":{"S":"t"},"n":{"N":"1.50"},"b":{"BOOL":true},"z":{"NULL":true},` +
				`"l":{"L":[{"N":"1"},{"S":"x"},{"NULL":true}]},"m":{"M":{"k":{"S":"v"}}},` +
				`"ss":{"SS":["b","a"]},"ns":{"NS":["2","1"]}}`,
		},
		{name: "binary is left out", definition: `{"x":{"B":"AAEC"}}`, wantBody: `{}`},
		{name: "a binary set is left out", definition: `{"x":{"BS":["AAEC"]}}`, wantBody: `{}`},
		{name: "too deep is left out", definition: `{"x":` + nested(70) + `}`, wantBody: `{}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			require.NoError(t, env.srv.Put(deltaTable, typedItem("a", tt.definition)))

			got, err := env.storeOn(t).Get(t.Context(), objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantBody, string(got.Bytes))
		})
	}
}

// A file over the limit is too large.
func TestStore_Get_Limit(t *testing.T) {
	t.Parallel()

	_, store, first := seeded(t)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: deltaKey, Limit: 4})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	// the refusal leaves the state as it was: the next read with room is the unchanged file
	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: deltaKey, ETag: first.etag, Limit: bodyLimit})
	require.ErrorIs(t, err, objectstore.ErrNotModified)
}

// The file is written with the wire option set, so markup characters keep the escapes that clients and GO Feature
// Flag see (the bytes are what the ETag is made of).
func TestStore_Get_WireEscapes(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	require.NoError(t, env.srv.Put(deltaTable, typedItem("a", `{"s":{"S":"x<y>&z"}}`)))

	got, err := env.storeOn(t).Get(t.Context(), objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})
	require.NoError(t, err)
	assert.Contains(t, string(got.Bytes), `{"a":{"s":"x\u003cy\u003e\u0026z"}}`)
}
