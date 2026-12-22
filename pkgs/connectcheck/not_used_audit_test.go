package connectcheck_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

func TestRun_NotUsedSkipsImmediately(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantResult connectcheck.Verdict
		wantTries  int32
		gated      bool
	}{
		{
			name:       "gated target skips without retrying",
			gated:      true,
			wantTries:  1,
			wantResult: connectcheck.ResultSkipped,
		},
		{
			name:       "ungated target skips without retrying",
			gated:      false,
			wantTries:  1,
			wantResult: connectcheck.ResultSkipped,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				tries atomic.Int32
				got   []*connectcheck.Result
			)

			connectcheck.Run(t.Context(), []connectcheck.Target{{
				Name:  "unused",
				Gated: tt.gated,
				Bound: 5 * time.Second,
				Check: func(context.Context) error {
					tries.Add(1)

					return connectcheck.ErrNotUsed
				},
			}}, func(res *connectcheck.Result) {
				got = append(got, res)
			})

			assert.Equal(t, tt.wantTries, tries.Load(), "ErrNotUsed must not be retried")
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantResult, got[0].Result)
		})
	}
}
