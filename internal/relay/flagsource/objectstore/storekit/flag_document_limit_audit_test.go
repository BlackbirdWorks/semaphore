package storekit_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

func TestFlagDocument_Add_LimitIncludesClosingBrace(t *testing.T) {
	t.Parallel()

	// Document for {"a":1} is 7 bytes including the closing '}'.
	const exactBytes = 7

	tests := []struct {
		wantErr error
		name    string
		limit   int64
	}{
		{name: "limit equal to final length succeeds", limit: exactBytes},
		{name: "limit one byte over final length succeeds", limit: exactBytes + 1},
		{name: "limit one byte under final length fails", limit: exactBytes - 1, wantErr: objectstore.ErrTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := storekit.NewFlagDocument("p:", tt.limit)
			err := doc.Add("p:a", []byte(`1`))

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			out := doc.Bytes()
			assert.LessOrEqual(t, int64(len(out)), tt.limit)
			assert.Equal(t, `{"a":1}`, string(out))
		})
	}
}
