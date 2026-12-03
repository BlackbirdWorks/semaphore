package semaphore_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// jsonOf returns the JSON document a response body is sent as.
func jsonOf(t *testing.T, v any) string {
	t.Helper()

	b, err := jsonv2.Marshal(v, jsonkit.Wire())
	require.NoError(t, err)

	return string(b)
}
