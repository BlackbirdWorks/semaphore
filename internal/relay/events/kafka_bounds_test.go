package events_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The bounds of one send that the block leaves unset are derived from the flush deadline of the exporter (the largest
// of the flush interval, 30 seconds and the retry budget), so that a send the broker does not answer ends with an
// error of sarama before the deadline. A value the block sets is never changed, and a derived one never exceeds the
// sarama default.
func TestKafkaBoundsOfASendFollowTheFlushDeadline(t *testing.T) {
	t.Parallel()

	type bounds struct {
		dial, write, read, produce, backoff time.Duration
		retries                             int
	}

	tests := []struct {
		name     string
		extra    string
		deadline time.Duration
		want     bounds
	}{
		{
			name:  "the default flush interval of 60 seconds",
			extra: "", deadline: time.Minute,
			want: bounds{
				dial: 5612500 * time.Microsecond, write: 5612500 * time.Microsecond, read: 11225 * time.Millisecond,
				produce: 5612500 * time.Microsecond, retries: 1, backoff: 100 * time.Millisecond,
			},
		},
		{
			name:  "a flush interval below 30 seconds counts as 30 seconds",
			extra: "    flushInterval: 5s\n", deadline: 30 * time.Second,
			want: bounds{
				dial: 2800 * time.Millisecond, write: 2800 * time.Millisecond, read: 5600 * time.Millisecond,
				produce: 2800 * time.Millisecond, retries: 1, backoff: 100 * time.Millisecond,
			},
		},
		{
			name:  "a long retry budget keeps the sarama defaults",
			extra: "    flushInterval: 30m\n", deadline: 30 * time.Minute,
			want: bounds{
				dial: 30 * time.Second, write: 30 * time.Second, read: 30 * time.Second,
				produce: 10 * time.Second, retries: 1, backoff: 100 * time.Millisecond,
			},
		},
		{
			name: "values of the block are kept, the others derived",
			extra: "      net: {dialTimeout: 1s, readTimeout: 2s}\n" +
				"      producer: {timeout: 3s, retry: {max: 2, backoff: 500ms}}\n    flushInterval: 30s\n",
			deadline: 30 * time.Second,
			want: bounds{
				dial: time.Second, write: 1791666666 * time.Nanosecond, read: 2 * time.Second,
				produce: 3 * time.Second, retries: 2, backoff: 500 * time.Millisecond,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp, _, err := buildKafka(t, tt.extra, nil)
			require.NoError(t, err)
			require.NotNil(t, exp.Settings.Config)

			cfg := exp.Settings.Config
			got := bounds{
				dial: cfg.Net.DialTimeout, write: cfg.Net.WriteTimeout, read: cfg.Net.ReadTimeout,
				produce: cfg.Producer.Timeout, backoff: cfg.Producer.Retry.Backoff, retries: cfg.Producer.Retry.Max,
			}
			assert.Equal(t, tt.want, got)

			// the worst case of one send stays under the deadline: every attempt dials, writes and reads, and a retry
			// waits its backoff
			worst := time.Duration(got.retries+1)*(got.dial+got.write+got.read) +
				time.Duration(got.retries)*got.backoff

			assert.LessOrEqual(t, worst, tt.deadline*3/4, "a send ends with an error before the deadline")
			assert.NoError(t, cfg.Validate())
		})
	}
}
