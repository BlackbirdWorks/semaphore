package latency_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/loadtest/internal/latency"
)

// TestBucket: the upper bound of the bucket of a duration is at least that duration, the bounds only grow with
// the buckets, and a duration under one nanosecond is in the bucket of one.
func TestBucket(t *testing.T) {
	t.Parallel()

	prev := time.Duration(0)

	for ns := int64(1); ns < 1<<40; ns = ns*3/2 + 1 {
		b := latency.Bucket(ns)
		up := latency.Upper(b)
		assert.GreaterOrEqual(t, int64(up), ns, "ns=%d", ns)
		assert.GreaterOrEqual(t, up, prev)
		prev = up
	}

	assert.Equal(t, latency.Bucket(1), latency.Bucket(-5))
	assert.Less(t, latency.Bucket(1<<62), latency.Buckets)
}

func TestQuantile(t *testing.T) {
	t.Parallel()

	hist := make([]int64, latency.Buckets)
	hist[latency.Bucket(100)] = 9
	hist[latency.Bucket(10_000)] = 1

	tests := []struct {
		name  string
		hist  []int64
		total int64
		q     float64
		want  time.Duration
	}{
		{name: "no sample", hist: make([]int64, latency.Buckets), q: 0.5},
		{name: "median", hist: hist, total: 10, q: 0.5, want: latency.Upper(latency.Bucket(100))},
		{name: "tail", hist: hist, total: 10, q: 0.99, want: latency.Upper(latency.Bucket(10_000))},
		{
			name:  "a total the counts do not reach",
			hist:  hist,
			total: 20,
			q:     0.99,
			want:  latency.Upper(latency.Buckets - 1),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, latency.Quantile(tt.hist, tt.total, tt.q))
		})
	}
}
