//go:build docker

package valkeysegment_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// TestE2EInit_KeyOfAnotherType: a real Valkey and a real Redis answer WRONGTYPE to the start check when the key of the
// segment holds a string. The error says the key holds a value of another type and never prints the value (the text
// of this error is what the start log shows).
func TestE2EInit_KeyOfAnotherType(t *testing.T) {
	t.Parallel()

	const stored = "a-plain-string-that-must-not-be-printed"

	for _, image := range []string{valkeyImage, redisImage} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, image)
			opt := srv.option(plainDial)
			loadKeyValue(t, seed(t, opt), keyBeta, stored)

			prov := e2eProvider(t, opt, nil)

			err := prov.Init(context.Background())

			require.ErrorIs(t, err, valkeysegment.ErrServer)
			assert.Contains(t, err.Error(), "the key holds a value of another type")
			assert.NotContains(t, err.Error(), stored)
		})
	}
}

func loadKeyValue(tb testing.TB, client valkey.Client, key, value string) {
	tb.Helper()

	require.NoError(tb, client.Do(context.Background(), client.B().Set().Key(key).Value(value).Build()).Error())
}
