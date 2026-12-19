//go:build docker

package redissegment_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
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
			require.NoError(t, srv.client.Set(context.Background(), "semaphore:segment:{beta}", stored, 0).Err())

			prov := e2eProvider(t, srv, nil)

			err := prov.Init(context.Background())

			require.ErrorIs(t, err, redissegment.ErrServer)
			assert.Contains(t, err.Error(), "the key holds a value of another type")
			assert.NotContains(t, err.Error(), stored)
		})
	}
}
