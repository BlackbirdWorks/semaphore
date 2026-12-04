package notification_test

import (
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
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
					fixtures.FlagKeyTest: &flagdef.InternalFlag{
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
					},
					fixtures.FlagKeyTestSecond: &flagdef.InternalFlag{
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
					},
				},
				newCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: &flagdef.InternalFlag{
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
					},
				},
			},
			want: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{
					fixtures.FlagKeyTestSecond: &flagdef.InternalFlag{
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
					},
				},
				Added:   map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{},
			},
		},
		{
			name: "Added flag",
			args: args{
				oldCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: &flagdef.InternalFlag{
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
					},
				},
				newCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: &flagdef.InternalFlag{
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
					},
					fixtures.FlagKeyTestSecond: &flagdef.InternalFlag{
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
					},
				},
			},
			want: notifier.DiffCache{
				Added: map[string]flagdef.Flag{
					fixtures.FlagKeyTestSecond: &flagdef.InternalFlag{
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
					},
				},
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{},
			},
		},
		{
			name: "Updated flag",
			args: args{
				oldCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: &flagdef.InternalFlag{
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
					},
				},
				newCache: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: &flagdef.InternalFlag{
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
					},
				},
			},
			want: notifier.DiffCache{
				Added:   map[string]flagdef.Flag{},
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTest: {
						Before: &flagdef.InternalFlag{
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
						},
						After: &flagdef.InternalFlag{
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
						},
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

			svc.Notify(tt.args.oldCache, tt.args.newCache, slog.New(slog.DiscardHandler))
			svc.Close()

			assert.Equal(t, []notifier.DiffCache{tt.want}, rec.diffs())
		})
	}
}

// recordingNotifier keeps the differences that it is told about.
type recordingNotifier struct {
	got []notifier.DiffCache
	mu  sync.Mutex
}

func (r *recordingNotifier) Notify(diff notifier.DiffCache) error {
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
