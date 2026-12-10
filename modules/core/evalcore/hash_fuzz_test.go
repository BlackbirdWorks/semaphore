package evalcore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// FuzzBuildHash checks that the allocation-free hash matches Hash(flag+key)
// for every input, including the zero maxPercentage short-circuit, and that a
// non-zero maxPercentage always yields a bucket in range.
func FuzzBuildHash(f *testing.F) {
	f.Add(fixtures.FlagKeyMy, userKeyUUID(), uint32(100000))
	f.Add("", userKeyUUID(), uint32(100000))
	f.Add("", "", uint32(100000))
	f.Add("", "", uint32(0))
	f.Add("flàg", "ключ", uint32(1000))
	f.Add("flag", fixtures.ContextKindUser, uint32(4294967295))
	f.Fuzz(func(t *testing.T, flagKey, bucketingKey string, maxPercentage uint32) {
		got := evalcore.BuildHash(flagKey, bucketingKey, maxPercentage)
		if maxPercentage == 0 {
			assert.Equal(t, uint32(0), got)

			return
		}

		assert.Equal(t, evalcore.Hash(flagKey+bucketingKey)%maxPercentage, got)
		assert.Less(t, got, maxPercentage)
	})
}

func userKeyUUID() string {
	return testsecret.Decode("ZTU2ZjYyOGUtOTgxNy00OThmLWFlMzgtNDk2MWU5YzJiYjIx")
}
