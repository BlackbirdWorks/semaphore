package evalcore

const (
	fnvOffset32 = 2166136261
	fnvPrime32  = 16777619
)

// Hash is the 32-bit FNV-1a hash of s. It does not allocate.
func Hash(s string) uint32 {
	hashVal := uint32(fnvOffset32)
	for i := range len(s) {
		hashVal ^= uint32(s[i])
		hashVal *= fnvPrime32
	}

	return hashVal
}

// HashBytes is [Hash] of a byte slice: HashBytes(b) == Hash(string(b)), without copying b.
func HashBytes(b []byte) uint32 {
	hashVal := uint32(fnvOffset32)
	for _, c := range b {
		hashVal ^= uint32(c)
		hashVal *= fnvPrime32
	}

	return hashVal
}

// BuildHash is building the hash based on the different properties of the evaluation.
func BuildHash(flagName, bucketingKey string, maxPercentage uint32) uint32 {
	// this is not supposed to happen, but to avoid a crash if maxPercentage is 0 we are returning 0
	if maxPercentage == uint32(0) {
		return uint32(0)
	}
	// FNV-1a over flagName then bucketingKey, same result as Hash(flagName+bucketingKey)
	// without allocating the concatenated string.
	hashVal := uint32(fnvOffset32)
	for i := range len(flagName) {
		hashVal ^= uint32(flagName[i])
		hashVal *= fnvPrime32
	}

	for i := range len(bucketingKey) {
		hashVal ^= uint32(bucketingKey[i])
		hashVal *= fnvPrime32
	}

	return hashVal % maxPercentage
}
