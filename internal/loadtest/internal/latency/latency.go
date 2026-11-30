// Package latency is the latency histogram of the soak harness: log scale buckets, four sub-buckets per power of
// two of a nanosecond, and the quantiles read from the counts.
package latency

import (
	"math/bits"
	"time"
)

const (
	// subBuckets is the number of sub-buckets per power of two.
	subBuckets    = 4
	subBucketBits = 2
	subBucketMask = subBuckets - 1
	// Buckets is the length of a histogram: 64 powers of two.
	Buckets = 64 * subBuckets
)

// Bucket maps a duration in nanoseconds to the index of its bucket. A duration under one nanosecond is in the
// bucket of one.
func Bucket(durNs int64) int {
	if durNs < 1 {
		durNs = 1
	}

	bitLen := bits.Len64(uint64(durNs)) - 1

	sub := 0
	if bitLen >= subBucketBits {
		sub = int((uint64(durNs) >> (bitLen - subBucketBits)) & subBucketMask)
	}

	return bitLen*subBuckets + sub
}

// Upper is the upper bound of the bucket: every duration of the bucket is at most that.
func Upper(b int) time.Duration {
	l, sub := b/subBuckets, b%subBuckets
	if l < subBucketBits {
		return time.Duration(1 << (l + 1))
	}

	return time.Duration(int64(subBuckets+sub+1) << (l - subBucketBits))
}

// Quantile is the upper bound of the bucket that holds the q-th quantile of the total counts in hist; zero when
// there are none.
func Quantile(hist []int64, total int64, q float64) time.Duration {
	if total == 0 {
		return 0
	}

	target := int64(float64(total) * q)

	var cum int64
	for i, c := range hist {
		cum += c
		if cum > target {
			return Upper(i)
		}
	}

	return Upper(len(hist) - 1)
}
