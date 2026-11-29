package stream_test

import (
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

const shortKey = "abc"

func TestKeyIdentity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
		want string
	}{
		{
			name: "a short key", key: shortKey,
			want: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
		},
		{
			name: "a UUID", key: "3f2b8c1e-9a4d-4e7b-b1c6-0d5a2e8f7c93",
			want: stream.DigestIdentity(sha256Of("3f2b8c1e-9a4d-4e7b-b1c6-0d5a2e8f7c93")),
		},
		{
			name: "empty", key: "",
			want: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, stream.KeyIdentity(tt.key))
		})
	}
}

func sha256Of(key string) *[sha256.Size]byte {
	digest := sha256.Sum256([]byte(key))

	return &digest
}
