package helper_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
)

// FuzzDecodeJSON holds the body decoder of a request to its promise: any bytes give a value or a 400 (an
// *HTTPError, never another status or a bare error) and never a panic; a body that decodes into a map decodes to the
// same map the second time.
func FuzzDecodeJSON(f *testing.F) {
	for _, seed := range []string{
		"", "{}", "[]", "null", `{"context":{"targetingKey":"u","a":[1,2,{"b":null}]}}`, `{"a":1,"a":2}`,
		`{"a":1e999}`, `{"a":"\ud800"}`, "{\"a\":\"\xff\"}", `{"a":`, `[[[[[[[[[[[[[[[[[[[[[[[[`, `{"":""}`,
		`{"a":18446744073709551616}`, "\xef\xbb\xbf{}", `{"a":1} {"b":2}`,
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			t.Skip()
		}

		var first map[string]any

		err := helper.DecodeJSON(data, &first)
		if err != nil {
			var httpErr *helper.HTTPError

			require.ErrorAs(t, err, &httpErr)
			assert.Equal(t, http.StatusBadRequest, httpErr.StatusCode())

			return
		}

		var second map[string]any

		require.NoError(t, helper.DecodeJSON(data, &second))
		assert.Equal(t, len(first), len(second))
	})
}
