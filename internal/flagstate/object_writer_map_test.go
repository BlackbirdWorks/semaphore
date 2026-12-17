package flagstate_test

import (
	"encoding/json/jsontext"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

type mapWriter map[string]any

func (m mapWriter) MarshalJSONTo(enc *jsontext.Encoder) error {
	w := flagstate.NewObjectWriter(enc)
	w.Key("m")
	w.Map(m)

	err := w.End()
	if err != nil {
		return fmt.Errorf("writing the map: %w", err)
	}

	return nil
}

type refMap struct {
	M map[string]any `json:"m"`
}

func TestObjectWriter_Map_MatchesTheDefaultEncoding(t *testing.T) {
	t.Parallel()

	type typed map[string]string

	tests := map[string]map[string]any{
		"empty":   {},
		"nil":     nil,
		"one key": {"a": "x"},
		"scalars": {
			"b": true, "s": "a<b>&c \xff", "i": 7, "i64": int64(-9), "u": uint64(math.MaxUint64),
			"f1": 1.0, "f2": 1e21, "f3": 0.1, "big": float64(1 << 62), "null": nil,
		},
		"nested": {
			"m": map[string]any{"z": 1, "a": []any{1, "x", nil, map[string]any{"k": false}}},
			"e": map[string]any{}, "l": []any{}, "nl": []any(nil), "nm": map[string]any(nil),
			"t": typed{"y": "1", "x": "2"}, "ts": []string{"p", "q"},
		},
		"nan": {"n": math.NaN()},
		"inf": {"n": math.Inf(1)},
	}

	for name, members := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			want, wantErr := jsonkit.Marshal(refMap{M: members})
			got, gotErr := jsonkit.Marshal(mapWriter(members))

			assert.Equal(t, wantErr != nil, gotErr != nil)

			if wantErr == nil {
				require.NoError(t, gotErr)
				assert.Equal(t, string(want), string(got))
			}
		})
	}
}
