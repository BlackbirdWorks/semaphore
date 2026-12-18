package boundedio_test

import (
	"bytes"
	"errors"
	"io"
	"strconv"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

var errStream = errors.New("stream failed")

// TestReadSized_AnswersAsReadAroundTheLimit checks that ReadSized answers as Read does for the same stream, whatever
// the declared length is: around the limit (one under, at, one over, far over), for streams that end clean, that fail
// after their data, that fail with the last byte, and that give one byte at a time.
func TestReadSized_AnswersAsReadAroundTheLimit(t *testing.T) {
	t.Parallel()

	const limit = 100

	streams := []struct {
		wrap func(r io.Reader) io.Reader
		name string
	}{
		{name: "clean", wrap: func(r io.Reader) io.Reader { return r }},
		{name: "one byte at a time", wrap: iotest.OneByteReader},
		{name: "error after the data", wrap: func(r io.Reader) io.Reader {
			return io.MultiReader(r, iotest.ErrReader(errStream))
		}},
		{name: "end with the last byte", wrap: iotest.DataErrReader},
	}

	for _, stream := range streams {
		for _, length := range []int{0, limit - 1, limit, limit + 1, limit * 40} {
			for _, size := range []int64{-1, 0, 1, limit - 1, limit, limit + 1, 4097} {
				t.Run(stream.name+"/"+strconv.Itoa(length)+"/"+strconv.FormatInt(size, 10), func(t *testing.T) {
					t.Parallel()

					data := bytes.Repeat([]byte("x"), length)

					want, wantErr := boundedio.Read(stream.wrap(bytes.NewReader(data)), limit)
					got, gotErr := boundedio.ReadSized(stream.wrap(bytes.NewReader(data)), size, limit)

					assert.Equal(t, want, got)
					assert.Equal(t, wantErr, gotErr)
				})
			}
		}
	}
}
