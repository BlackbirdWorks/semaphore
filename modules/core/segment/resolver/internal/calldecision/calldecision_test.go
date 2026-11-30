package calldecision_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/calldecision"
)

type event string

const (
	expire event = "expire"
	ret    event = "return"
)

func TestDecision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		events       []event
		wantLate     []bool // the result of each return
		wantExpired  []bool // whether each expire ran its callback
		wantOverdues int    // callbacks that ran
	}{
		{
			name:         "the store returns in time and the deadline comes after: nothing is overdue",
			events:       []event{ret, expire},
			wantLate:     []bool{false},
			wantExpired:  []bool{false},
			wantOverdues: 0,
		},
		{
			name: "the deadline comes first: the late return counts for nothing", events: []event{expire, ret},
			wantLate: []bool{true}, wantExpired: []bool{true}, wantOverdues: 1,
		},
		{
			name: "no deadline at all", events: []event{ret},
			wantLate: []bool{false}, wantExpired: []bool{}, wantOverdues: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dec calldecision.Decision

			overdues := 0
			late := []bool{}
			expired := []bool{}

			for _, ev := range tt.events {
				if ev == ret {
					late = append(late, dec.Return())

					continue
				}

				expired = append(expired, dec.Expire(func() { overdues++ }))
			}

			assert.Equal(t, tt.wantLate, late)
			assert.Equal(t, tt.wantExpired, expired)
			assert.Equal(t, tt.wantOverdues, overdues)
		})
	}
}
