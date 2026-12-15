package boundedio_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// FuzzReadSized holds the sized reader to the plain one: for any body, declared size and limit it gives the same bytes
// as boundedio.Read or the same refusal; the bytes are the body and never more than the limit; a refusal is
// boundedio.ErrTooLarge and gives no bytes.
func FuzzReadSized(f *testing.F) {
	f.Add([]byte("hello"), int64(5), int64(10))
	f.Add([]byte("hello"), int64(50), int64(10))
	f.Add([]byte("hello"), int64(2), int64(10))
	f.Add([]byte("hello"), int64(0), int64(5))
	f.Add([]byte("hello"), int64(-1), int64(4))
	f.Add([]byte(""), int64(1), int64(0))
	f.Add([]byte("abc"), int64(4096), int64(4096))
	f.Add([]byte("abc"), int64(9223372036854775807), int64(9223372036854775807))

	f.Fuzz(func(t *testing.T, body []byte, size, limit int64) {
		if limit < 0 || len(body) > 1<<16 {
			t.Skip()
		}

		got, err := boundedio.ReadSized(bytes.NewReader(body), size, limit)

		want, wantErr := boundedio.Read(bytes.NewReader(body), limit)
		if wantErr != nil {
			require.ErrorIs(t, wantErr, boundedio.ErrTooLarge)
			require.ErrorIs(t, err, boundedio.ErrTooLarge)
			assert.Nil(t, got)

			return
		}

		require.NoError(t, err)
		assert.Equal(t, want, got)
		assert.Equal(t, body, got)
		assert.LessOrEqual(t, int64(len(got)), limit)
	})
}
