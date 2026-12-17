package flagstate_test

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

var errWrite = errors.New("write refused")

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errWrite }

func TestObjectWriter_WritesTheKeysInOrder(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	w := flagstate.NewObjectWriter(jsontext.NewEncoder(&out))
	w.Key("z")
	w.Raw([]byte(`{"b":1,"a":[2]}`))
	w.Key("s")
	w.String("<&>")
	w.Key("n")
	w.Int(-7)
	w.Key("b")
	w.Bool(true)
	w.Key("m")
	w.Any(map[string]any{"k": 1})

	require.NoError(t, w.End())
	assert.JSONEq(t, `{"z":{"b":1,"a":[2]},"s":"<&>","n":-7,"b":true,"m":{"k":1}}`, out.String())

	// the order of the keys, and of the keys inside the stored bytes, is the point: JSONEq does not see it
	last := -1

	for _, key := range []string{`"z":{"b":1,"a":[2]}`, `"s":"<&>"`, `"n":-7`, `"b":true`, `"m":{"k":1}`} {
		at := strings.Index(out.String(), key)
		require.Greater(t, at, last, key)

		last = at
	}
}

func rawThatIsNotJSON(w *flagstate.ObjectWriter) {
	w.Key("a")
	w.Raw([]byte(`{`))
}

func anyThatIsNotJSON(w *flagstate.ObjectWriter) {
	w.Key("a")
	w.Any(make(chan int))
}

func TestObjectWriter_KeepsTheFirstError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		write func(w *flagstate.ObjectWriter)
		name  string
	}{
		{name: "invalid raw value", write: rawThatIsNotJSON},
		{name: "unsupported value", write: anyThatIsNotJSON},
		{name: "value without key", write: func(w *flagstate.ObjectWriter) { w.Int(1) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			w := flagstate.NewObjectWriter(jsontext.NewEncoder(&out))
			tt.write(&w)
			w.Key("later")
			w.Raw([]byte(`1`))
			w.Any(1)

			require.Error(t, w.End())
		})
	}
}

func TestObjectWriter_ReportsAWriteError(t *testing.T) {
	t.Parallel()

	w := flagstate.NewObjectWriter(jsontext.NewEncoder(failingWriter{}))
	w.Key("a")
	w.String("b")

	require.ErrorIs(t, w.End(), errWrite)
}
