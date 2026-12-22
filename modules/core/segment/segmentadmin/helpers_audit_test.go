package segmentadmin_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

func TestStoreHelpers_PTTLOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		millis     int64
		wantExists bool
		wantTTL    time.Duration
	}{
		{name: "missing", millis: segmentadmin.TTLMissing},
		{name: "no expiry", millis: segmentadmin.TTLNone, wantExists: true},
		{name: "zero rounds up to 1ms", millis: 0, wantExists: true, wantTTL: time.Millisecond},
		{name: "positive duration", millis: 250, wantExists: true, wantTTL: 250 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotExists, gotTTL := segmentadmin.PTTLOf(tt.millis)
			assert.Equal(t, tt.wantExists, gotExists)
			assert.Equal(t, tt.wantTTL, gotTTL)
		})
	}
}

func TestStoreHelpers_ScriptVerb(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		want   string
		remove bool
	}{
		{name: "add", remove: false, want: "add"},
		{name: "remove", remove: true, want: "rem"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, segmentadmin.ScriptVerb(tt.remove))
		})
	}
}

func TestStoreHelpers_StageOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		code       int64
		wantCount  int64
		wantResult segmentadmin.StageResult
	}{
		{name: "lock lost", code: -1, wantResult: segmentadmin.StageLockLost},
		{name: "temp gone", code: -2, wantResult: segmentadmin.StageTempGone},
		{name: "staged count", code: 42, wantCount: 42, wantResult: segmentadmin.Staged},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotCount, gotResult := segmentadmin.StageOf(tt.code)
			assert.Equal(t, tt.wantCount, gotCount)
			assert.Equal(t, tt.wantResult, gotResult)
		})
	}
}

func TestStoreHelpers_CommitOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		code     int64
		wantRes  segmentadmin.CommitResult
		wantFell bool
	}{
		{name: "committed", code: 0, wantRes: segmentadmin.Committed},
		{name: "lock lost", code: 1, wantRes: segmentadmin.LockLost},
		{name: "temp gone", code: 2, wantRes: segmentadmin.TempGone},
		{name: "count mismatch", code: 3, wantRes: segmentadmin.CountMismatch},
		{name: "committed with fallback delete", code: 4, wantRes: segmentadmin.Committed, wantFell: true},
		{name: "already committed", code: 5, wantRes: segmentadmin.AlreadyCommitted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotRes, gotFell := segmentadmin.CommitOf(tt.code)
			assert.Equal(t, tt.wantRes, gotRes)
			assert.Equal(t, tt.wantFell, gotFell)
		})
	}
}

func TestGuard_Script(t *testing.T) {
	t.Parallel()

	tests := []struct {
		guard     *segmentadmin.Guard
		wantErr   error
		name      string
		key       string
		wantLock  string
		wantToken string
	}{
		{name: "nil guard", key: "k", wantErr: segmentadmin.ErrBadOptions},
		{name: "missing token", guard: &segmentadmin.Guard{Lock: "l"}, key: "k", wantErr: segmentadmin.ErrBadOptions},
		{name: "missing lock", guard: &segmentadmin.Guard{Token: "t"}, key: "k", wantErr: segmentadmin.ErrBadOptions},
		{
			name:      "unchecked uses key and empty token",
			guard:     &segmentadmin.Guard{Lock: "l", Token: "t", Unchecked: true},
			key:       "k",
			wantLock:  "k",
			wantToken: "",
		},
		{
			name:      "checked uses lock and token",
			guard:     &segmentadmin.Guard{Lock: "l", Token: "t"},
			key:       "k",
			wantLock:  "l",
			wantToken: "t",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotLock, gotToken, err := tt.guard.Script(tt.key)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantLock, gotLock)
			assert.Equal(t, tt.wantToken, gotToken)
		})
	}
}

func TestSyncWithAndRoundWith(t *testing.T) {
	t.Parallel()

	newSource := func(t *testing.T) (segmentadmin.RoundStore, *segmentadmin.Target, *segmentadmin.ObjectSource) {
		t.Helper()

		objs := admintest.NewObjects(10)
		objs.Put(keyA, []byte("u1\nu2\n"), false)

		return admintest.New(),
			&segmentadmin.Target{Name: "s", Key: liveKey},
			segmentadmin.NewObjectSource(objs, segmentadmin.ObjectRef{Bucket: bucket, Key: keyA}, 0)
	}

	tests := []struct {
		name        string
		run         func(t *testing.T) (segmentadmin.Outcome, string, error)
		wantErr     error
		wantOutcome segmentadmin.Outcome
		wantFP      bool
	}{
		{
			name: "SyncRoundWith requires Apply",
			run: func(t *testing.T) (segmentadmin.Outcome, string, error) {
				t.Helper()

				store, target, src := newSource(t)
				round := segmentadmin.SyncRoundWith(t.Context(), store, target, src, &segmentadmin.SyncOptions{})

				return round.Outcome, "", round.Err
			},
			wantOutcome: segmentadmin.OutcomeFailed,
			wantErr:     segmentadmin.ErrBadOptions,
		},
		{
			name: "SyncRoundWith invokes Apply with fingerprint",
			run: func(t *testing.T) (segmentadmin.Outcome, string, error) {
				t.Helper()

				store, target, src := newSource(t)

				var gotFP string

				round := segmentadmin.SyncRoundWith(t.Context(), store, target, src, &segmentadmin.SyncOptions{
					Apply: func(_ context.Context, _ segmentadmin.Source, fingerprint string) (*segmentadmin.Report, error) {
						gotFP = fingerprint

						return &segmentadmin.Report{Swapped: true, Added: 2}, nil
					},
				})

				return round.Outcome, gotFP, round.Err
			},
			wantOutcome: segmentadmin.OutcomeChanged,
			wantFP:      true,
		},
		{
			name: "SyncWith requires Apply",
			run: func(t *testing.T) (segmentadmin.Outcome, string, error) {
				t.Helper()

				store, target, src := newSource(t)

				err := segmentadmin.SyncWith(t.Context(), store, target, src, &segmentadmin.SyncOptions{})
				if err != nil {
					return segmentadmin.OutcomeFailed, "", fmt.Errorf("sync with: %w", err)
				}

				return segmentadmin.OutcomeFailed, "", nil
			},
			wantOutcome: segmentadmin.OutcomeFailed,
			wantErr:     segmentadmin.ErrBadOptions,
		},
		{
			name: "SyncWith runs one round and exits when context cancels in Wait",
			run: func(t *testing.T) (segmentadmin.Outcome, string, error) {
				t.Helper()

				store, target, src := newSource(t)

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				var gotFP string

				err := segmentadmin.SyncWith(ctx, store, target, src, &segmentadmin.SyncOptions{
					Apply: func(_ context.Context, _ segmentadmin.Source, fingerprint string) (*segmentadmin.Report, error) {
						gotFP = fingerprint

						return &segmentadmin.Report{Swapped: true, Added: 2}, nil
					},
					Wait: func(context.Context, time.Duration) error {
						cancel()

						return nil
					},
				})
				if err != nil {
					return segmentadmin.OutcomeChanged, gotFP, fmt.Errorf("sync with: %w", err)
				}

				return segmentadmin.OutcomeChanged, gotFP, nil
			},
			wantOutcome: segmentadmin.OutcomeChanged,
			wantFP:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			outcome, fingerprint, err := tt.run(t)
			assert.Equal(t, tt.wantOutcome, outcome)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantFP, fingerprint != "")
		})
	}
}
