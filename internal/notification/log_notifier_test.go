package notification_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// keyField is the log attribute that carries the key of the flag.
const keyField = "key"

type logNotifierCase struct {
	diff        notifier.DiffCache
	expectedLog *wantLog
	name        string
}

// wantLog is the one record a notifier case must log: its message, level and every attribute.
type wantLog struct {
	Attrs   map[string]any
	Message string
	Level   slog.Level
}

func runLogNotifierTests(t *testing.T, tests []logNotifierCase) {
	t.Helper()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			c := &notification.LogNotifier{}
			//nolint:errcheck // error is intentionally ignored; test asserts resulting state or logs
			_ = c.Notify(logctx.With(t.Context(), logger), tt.diff)

			entries := logs.All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, tt.expectedLog.Message, entries[0].Message)
			assert.Equal(t, tt.expectedLog.Level, entries[0].Level)
			assert.Equal(t, tt.expectedLog.Attrs, entries[0].ContextMap())
		})
	}
}

func TestLogNotifier_Notify(t *testing.T) {
	t.Parallel()

	runLogNotifierTests(t, []logNotifierCase{
		{
			name: "Flag deleted",
			diff: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{
					fixtures.FlagKeyTest: plainFlag(),
				},
				Updated: map[string]notifier.DiffUpdated{},
				Added:   map[string]flagdef.Flag{},
			},
			expectedLog: &wantLog{
				Message: "flag removed",
				Level:   slog.LevelInfo,
				Attrs: map[string]any{
					keyField: fixtures.FlagKeyTest,
				},
			},
		},
		{
			name: "Update flag",
			diff: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTest: {
						Before: ruleFlag(),
						After:  plainFlag(),
					},
				},
				Added: map[string]flagdef.Flag{},
			},
			expectedLog: &wantLog{
				Message: "flag updated",
				Level:   slog.LevelInfo,
				Attrs: map[string]any{
					keyField: fixtures.FlagKeyTest,
				},
			},
		},
		{
			name: "Disable flag",
			diff: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTest: {
						Before: ruleFlag(),
						After:  disabledRuleFlag(),
					},
				},
				Added: map[string]flagdef.Flag{},
			},
			expectedLog: &wantLog{
				Message: "flag is turned OFF",
				Level:   slog.LevelInfo,
				Attrs: map[string]any{
					keyField: fixtures.FlagKeyTest,
				},
			},
		},
		{
			name: "Add flag",
			diff: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{},
				Added: map[string]flagdef.Flag{
					"add-test-flag": ruleFlag(),
				},
			},
			expectedLog: &wantLog{
				Message: "flag added",
				Level:   slog.LevelInfo,
				Attrs: map[string]any{
					keyField: "add-test-flag",
				},
			},
		},
		{
			name: "Enable flag",
			diff: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTest: {
						After:  ruleFlag(),
						Before: disabledRuleFlag(),
					},
				},
				Added: map[string]flagdef.Flag{},
			},
			expectedLog: &wantLog{
				Message: "flag is turned ON",
				Level:   slog.LevelInfo,
				Attrs: map[string]any{
					keyField: fixtures.FlagKeyTest,
				},
			},
		},
	})
}

// plainFlag is a flag with variations and a default rule, and no rules.
func plainFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations: &map[string]*any{
			fixtures.VariationDefault: new(any(false)),
			fixtures.VariationFalse:   new(any(false)),
			fixtures.VariationTrue:    new(any(true)),
		},
		DefaultRule: &flagdef.Rule{
			Name: new(fixtures.RuleDefault),
			Percentages: &map[string]float64{
				fixtures.VariationFalse: 0,
				fixtures.VariationTrue:  100,
			},
		},
	}
}

// ruleFlag is plainFlag with one rule.
func ruleFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Rules: &[]flagdef.Rule{
			{
				Name:  new(fixtures.RuleOne),
				Query: new(fixtures.QueryKeyEqRandomKey),
				Percentages: &map[string]float64{
					fixtures.VariationFalse: 0,
					fixtures.VariationTrue:  100,
				},
			},
		},
		Variations: &map[string]*any{
			fixtures.VariationDefault: new(any(false)),
			fixtures.VariationFalse:   new(any(false)),
			fixtures.VariationTrue:    new(any(true)),
		},
		DefaultRule: &flagdef.Rule{
			Name:            new(fixtures.RuleDefault),
			VariationResult: new(fixtures.VariationDefault),
		},
	}
}

// disabledRuleFlag is ruleFlag, disabled.
func disabledRuleFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Rules: &[]flagdef.Rule{
			{
				Name:  new(fixtures.RuleOne),
				Query: new(fixtures.QueryKeyEqRandomKey),
				Percentages: &map[string]float64{
					fixtures.VariationFalse: 0,
					fixtures.VariationTrue:  100,
				},
			},
		},
		Variations: &map[string]*any{
			fixtures.VariationDefault: new(any(false)),
			fixtures.VariationFalse:   new(any(false)),
			fixtures.VariationTrue:    new(any(true)),
		},
		DefaultRule: &flagdef.Rule{
			Name:            new(fixtures.RuleDefault),
			VariationResult: new(fixtures.VariationDefault),
		},
		Disable: new(true),
	}
}
