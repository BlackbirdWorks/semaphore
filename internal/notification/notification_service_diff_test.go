package notification_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestDispatcher_Notify_Difference(t *testing.T) {
	t.Parallel()

	type args struct {
		oldCache map[string]flagdef.Flag
		newCache map[string]flagdef.Flag
	}

	tests := []struct {
		want notifier.DiffCache
		args args
		name string
	}{
		{
			name: "Delete flag",
			args: args{
				oldCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest:       flagFalse(),
					fixtures.FlagKeyTestSecond: flagFalse(),
				},
				newCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: flagFalse(),
				},
			},
			want: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{
					fixtures.FlagKeyTestSecond: flagFalse(),
				},
				Added:   map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{},
			},
		},
		{
			name: "Added flag",
			args: args{
				oldCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: flagFalse(),
				},
				newCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest:       flagFalse(),
					fixtures.FlagKeyTestSecond: flagFalse(),
				},
			},
			want: notifier.DiffCache{
				Added: map[string]flagdef.Flag{
					fixtures.FlagKeyTestSecond: flagFalse(),
				},
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{},
			},
		},
		{
			name: "Updated flag",
			args: args{
				oldCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: flagFalse(),
				},
				newCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: flagTrue(),
				},
			},
			want: notifier.DiffCache{
				Added:   map[string]flagdef.Flag{},
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTest: {
						Before: flagFalse(),
						After:  flagTrue(),
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recordingNotifier{}
			svc := notification.NewDispatcher([]notifier.Notifier{rec})

			svc.Notify(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), tt.args.oldCache, tt.args.newCache)
			require.NoError(t, svc.Close(t.Context()))

			assert.Equal(t, []notifier.DiffCache{tt.want}, rec.diffs())
		})
	}
}

// recordingNotifier keeps the differences that it is told about.
type recordingNotifier struct {
	got []notifier.DiffCache
	mu  sync.Mutex
}

func (r *recordingNotifier) Notify(_ context.Context, diff notifier.DiffCache) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.got = append(r.got, diff)

	return nil
}

func (r *recordingNotifier) diffs() []notifier.DiffCache {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]notifier.DiffCache(nil), r.got...)
}

// flagFalse is a flag whose default variation is false.
func flagFalse() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations: &map[string]*any{
			fixtures.VariationDefault: new(any(false)),
			fixtures.VariationFalse:   new(any(false)),
			fixtures.VariationTrue:    new(any(true)),
		},
		DefaultRule: &flagdef.Rule{
			Name: new(fixtures.RuleOne),
			Percentages: &map[string]float64{
				fixtures.VariationFalse: 0,
				fixtures.VariationTrue:  100,
			},
		},
	}
}

// flagTrue is a flag whose default variation is true.
func flagTrue() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations: &map[string]*any{
			fixtures.VariationDefault: new(any(true)),
			fixtures.VariationFalse:   new(any(false)),
			fixtures.VariationTrue:    new(any(true)),
		},
		DefaultRule: &flagdef.Rule{
			Name: new(fixtures.RuleOne),
			Percentages: &map[string]float64{
				fixtures.VariationFalse: 0,
				fixtures.VariationTrue:  100,
			},
		},
	}
}
