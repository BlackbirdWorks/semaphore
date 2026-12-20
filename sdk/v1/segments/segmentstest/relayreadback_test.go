package segmentstest_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// answerProvider sets one fixed answer on every lookup it gets.
type answerProvider struct {
	segment.NoCapabilities

	state  segment.State
	absent bool
}

func (p answerProvider) Contains(_ context.Context, lookups []segment.Lookup) error {
	for i := range lookups {
		lookups[i].State = p.state
		lookups[i].Absent = p.absent
	}

	return nil
}

func TestRelayReadBack_Contains(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		wantError string
		missing   segment.MissingKey
		want      []bool
		provider  answerProvider
	}{
		"member":     {provider: answerProvider{state: segment.Member}, want: []bool{true, true}},
		"not member": {provider: answerProvider{state: segment.NotMember}, want: []bool{false, false}},
		"unanswered lookup is refused": {
			provider: answerProvider{state: segment.Unknown}, wantError: "has no answer",
		},
		"missing segment that means unknown is not a member": {
			provider: answerProvider{state: segment.Unknown, absent: true}, missing: segment.MissingUnknown,
			want: []bool{false, false},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			res, err := resolver.New(tt.provider, &resolver.Options{
				Default: resolver.SegmentOptions{NoCache: true, NoBreaker: true, Missing: tt.missing},
			})
			require.NoError(t, err)

			t.Cleanup(func() { assert.NoError(t, res.Shutdown(context.WithoutCancel(t.Context()))) })

			back := segmentstest.NewRelayReadBack(res, nil, "vip", segments.LayoutKeys)

			got, err := back.Contains(t.Context(), "a", "b")
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
