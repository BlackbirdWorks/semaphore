package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/flagspec"
)

const (
	abcSum   = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	emptySum = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

func TestChecksumOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want flagspec.Checksum
	}{
		{textABC, textABC, flagspec.Checksum{Algorithm: flagspec.AlgorithmSHA256, Value: abcSum}},
		{"empty input", "", flagspec.Checksum{Algorithm: flagspec.AlgorithmSHA256, Value: emptySum}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, flagspec.ChecksumOf([]byte(tt.in)))
		})
	}
}
