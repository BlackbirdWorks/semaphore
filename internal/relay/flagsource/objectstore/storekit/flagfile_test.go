package storekit_test

import (
	"encoding/json/jsontext"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

func TestFlagFile(t *testing.T) {
	t.Parallel()

	type put struct {
		name       string
		definition string
		wantErr    error
	}

	tests := []struct {
		name      string
		puts      []put
		limit     int64
		wantFile  string
		wantFound map[string]bool
	}{
		{
			name:  "names come out in order",
			limit: 100,
			puts:  []put{{name: "b", definition: `{"x":1}`}, {name: "a", definition: `{}`}},
			// the bytes do not depend on the order of the puts
			wantFile:  `{"a":{},"b":{"x":1}}`,
			wantFound: map[string]bool{"a": true, "b": true, "c": false},
		},
		{
			name:  "a later definition replaces the first and gives its size back",
			limit: 14,
			puts: []put{
				{name: "a", definition: `{"long":"aaaa"}`, wantErr: objectstore.ErrTooLarge},
				{name: "a", definition: `{}`},
				{name: "a", definition: `{"y":0}`},
			},
			wantFile: `{"a":{"y":0}}`,
		},
		{
			name:  "the count is the name, the definition and three bytes",
			limit: 6,
			puts:  []put{{name: "ab", definition: `{}`, wantErr: objectstore.ErrTooLarge}},
			// 2 + 2 + 3 = 7 is over 6
			wantFile: `{"ab":{}}`,
		},
		{
			name:  "a file at the limit is not too large",
			limit: 7,
			puts:  []put{{name: "ab", definition: `{}`}}, wantFile: `{"ab":{}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			file := storekit.NewFlagFile(tt.limit)

			for _, one := range tt.puts {
				err := file.Put(one.name, jsontext.Value(one.definition))
				if one.wantErr != nil {
					require.ErrorIs(t, err, one.wantErr)

					continue
				}

				require.NoError(t, err)
			}

			body, err := file.Marshal()
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantFile, string(body))

			for name, want := range tt.wantFound {
				_, found := file.Definition(name)
				assert.Equal(t, want, found, name)
			}
		})
	}
}
