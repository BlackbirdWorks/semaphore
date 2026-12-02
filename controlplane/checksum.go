package controlplane

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

const sha256HexLen = 64

// ChecksumOf returns the sha256 of the exact bytes, as lower-case hex. (The function is not named Checksum
// because that name is the wire type.)
func ChecksumOf(data []byte) Checksum {
	sum := sha256.Sum256(data)

	return Checksum{Algorithm: AlgorithmSHA256, Value: hex.EncodeToString(sum[:])}
}

// validChecksum checks the algorithm and the form of a checksum.
func validChecksum(sum Checksum) error {
	if sum.Algorithm != AlgorithmSHA256 {
		return fmt.Errorf("%w: %q", ErrUnsupportedChecksum, sum.Algorithm)
	}

	if !isLowerHex(sum.Value, sha256HexLen) {
		return fmt.Errorf("%w: want %d lower-case hex characters", ErrInvalidChecksum, sha256HexLen)
	}

	return nil
}
