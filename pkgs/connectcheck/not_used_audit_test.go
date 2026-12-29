package connectcheck_test

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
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

// A check that learns only at its bound that nothing uses the connection is skipped when the target says so: the
// deadline does not hide the answer.
func TestRun_UnusedAtTheBound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantResult connectcheck.Verdict
		unused     bool
	}{
		{name: "nothing uses the connection", unused: true, wantResult: connectcheck.ResultSkipped},
		{name: "the connection is used", wantResult: connectcheck.ResultFailed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				defer close(release)

				var got connectcheck.Result

				connectcheck.Run(t.Context(), []connectcheck.Target{{
					Name:   "store",
					Bound:  time.Second,
					Unused: func() bool { return tt.unused },
					// the check has not returned when the bound ends
					Check: func(context.Context) error {
						<-release

						return nil
					},
				}}, func(res *connectcheck.Result) { got = *res })

				assert.Equal(t, tt.wantResult, got.Result)
			})
		})
	}
}

// A target whose connection another use checks says nothing when its own use is not there: no line, no result and no
// count. With a use of its own it reports like any other.
func TestRun_UsedElsewhere(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err         error
		name        string
		wantSummary string
		wantResults int
	}{
		{name: "no use of its own", err: connectcheck.ErrNotUsed, wantSummary: "passed=0 failed=0 skipped=0"},
		{name: "a use of its own", wantSummary: "passed=1 failed=0 skipped=0", wantResults: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got []*connectcheck.Result

			logs := &strings.Builder{}
			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{
				Level: slog.LevelDebug,
			})))

			connectcheck.Run(ctx, []connectcheck.Target{{
				Name:          "shared",
				UsedElsewhere: true,
				Check:         func(context.Context) error { return tt.err },
			}}, func(res *connectcheck.Result) { got = append(got, res) })

			assert.Len(t, got, tt.wantResults)
			assert.Contains(t, logs.String(), tt.wantSummary)
			assert.Equal(t, tt.wantResults, strings.Count(logs.String(), "connection=shared"), logs.String())
		})
	}
}
