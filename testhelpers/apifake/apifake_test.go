package apifake_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/testhelpers/apifake"
)

func TestJournal(t *testing.T) {
	t.Parallel()

	var journal apifake.Journal[int]

	assert.Empty(t, journal.All())

	var wg sync.WaitGroup

	for i := range 3 {
		wg.Go(func() { journal.Add(i) })
	}

	wg.Wait()

	assert.ElementsMatch(t, []int{0, 1, 2}, journal.All())

	// the copy is the caller's
	all := journal.All()
	all[0] = 99

	assert.NotContains(t, journal.All(), 99)
}

func TestGate_Token(t *testing.T) {
	t.Parallel()

	var gate apifake.Gate

	assert.Empty(t, gate.Token())
	gate.RequireToken("tok")
	assert.Equal(t, "tok", gate.Token())
	gate.RequireToken("")
	assert.Empty(t, gate.Token())
}

func TestGate_Throttle(t *testing.T) {
	t.Parallel()

	reset := time.Unix(1_900_000_000, 0)

	tests := []struct {
		name       string
		reset      time.Time
		retry      int
		wantAnswer bool
		want       map[string]string
	}{
		{name: "not throttled"},
		{
			name: "a reset time", reset: reset, wantAnswer: true,
			want: map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": "1900000000"},
		},
		{
			name: "a wait", retry: 7, wantAnswer: true,
			want: map[string]string{"Retry-After": "7", "X-Ratelimit-Remaining": ""},
		},
		{
			name: "both", reset: reset, retry: 7, wantAnswer: true,
			want: map[string]string{"Retry-After": "7", "X-Ratelimit-Reset": "1900000000"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var gate apifake.Gate

			gate.Throttle(http.StatusTooManyRequests, "X-RateLimit-", tt.reset, tt.retry)

			rec := httptest.NewRecorder()

			assert.Equal(t, tt.wantAnswer, gate.Answered(rec))

			if !tt.wantAnswer {
				assert.Equal(t, http.StatusOK, rec.Code)

				return
			}

			assert.Equal(t, http.StatusTooManyRequests, rec.Code)

			for name, value := range tt.want {
				assert.Equal(t, value, rec.Header().Get(name), name)
			}

			// ended by zero values
			gate.Throttle(http.StatusTooManyRequests, "X-RateLimit-", time.Time{}, 0)
			assert.False(t, gate.Answered(httptest.NewRecorder()))
		})
	}
}
