package cache_test

import (
	"bytes"
	"context"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/notifier"
)

const diffBaseYAML = `
# the flags of the differential test
alpha:
  variations: {on: true, off: false}
  defaultRule:
    variation: on
bravo:
  variations: {on: true, off: false}
  targeting:
    - name: users
      query: key eq "u1"
      variation: on
    - name: others
      query: key eq "u9"
      variation: off
  defaultRule:
    variation: off
charlie:
  variations: {on: true, off: false}
  metadata:
    owner: team-a
  defaultRule:
    percentage: {on: 50, off: 50}
delta:
  variations: {on: true, off: false}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule:
        variation: off
  defaultRule:
    variation: on
`

// recorder is a notifier that keeps what it was told.
type recorder struct {
	diffs []string
	mu    sync.Mutex
}

func (r *recorder) Notify(_ context.Context, diff notifier.DiffCache) error {
	var parts []string

	for _, mark := range []struct {
		sign string
		keys []string
	}{
		{"+", slices.Sorted(maps.Keys(diff.Added))},
		{"-", slices.Sorted(maps.Keys(diff.Deleted))},
		{"~", slices.Sorted(maps.Keys(diff.Updated))},
	} {
		for _, key := range mark.keys {
			parts = append(parts, mark.sign+key)
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.diffs = append(r.diffs, strings.Join(parts, " "))

	return nil
}

func flagsOf(t *testing.T, text string) map[string]dto.DTO {
	t.Helper()

	flags := map[string]dto.DTO{}
	require.NoError(t, yaml.Unmarshal([]byte(text), &flags))

	return flags
}

// edited replaces the one place of the base flags that old names.
func edited(t *testing.T, old, replacement string) string {
	t.Helper()

	require.Equal(t, 1, strings.Count(diffBaseYAML, old), "the edit must name one place: %q", old)

	return strings.Replace(diffBaseYAML, old, replacement, 1)
}

// TestManager_Reload_DifferentialNotifications loads a set of flags and applies one kind of edit at a time. It pins
// the notifications that the reload sends (one text per notification, the added, deleted and updated keys) and whether
// the persistent file is written again. The expectations are what origin/main does: the test passes unchanged on both.
func TestManager_Reload_DifferentialNotifications(t *testing.T) {
	t.Parallel()

	const flagAdded = "echo:\n  variations: {on: true}\n  defaultRule:\n    variation: on\n"

	tests := []struct {
		name         string
		reloaded     string
		wantDiffs    []string
		wantFileSame bool
	}{
		{name: "nothing", reloaded: diffBaseYAML, wantFileSame: true},
		{
			name:         "whitespace and comments only",
			reloaded:     "# more\n\n" + strings.ReplaceAll(diffBaseYAML, ": ", ":   "),
			wantFileSame: true,
		},
		{
			name:      "a value",
			reloaded:  edited(t, "    variation: on\nbravo", "    variation: off\nbravo"),
			wantDiffs: []string{"~alpha"},
		},
		{name: "a rule", reloaded: edited(t, `key eq "u1"`, `key eq "u2"`), wantDiffs: []string{"~bravo"}},
		{name: "the order of the rules", reloaded: swapRules(t), wantDiffs: []string{"~bravo"}},
		{
			name:      "metadata only",
			reloaded:  edited(t, "owner: team-a", "owner: team-b"),
			wantDiffs: []string{"~charlie"},
		},
		{
			name:      "a percentage",
			reloaded:  edited(t, "{on: 50, off: 50}", "{on: 60, off: 40}"),
			wantDiffs: []string{"~charlie"},
		},
		{name: "a scheduled step", reloaded: edited(t, "2030-01-01", "2031-01-01"), wantDiffs: []string{"~delta"}},
		{name: "a flag added", reloaded: diffBaseYAML + flagAdded, wantDiffs: []string{"+echo"}},
		{name: "a flag removed", reloaded: withoutDelta(), wantDiffs: []string{"-delta"}},
		{name: "a flag renamed", reloaded: edited(t, "alpha:", "alpha2:"), wantDiffs: []string{"+alpha2 -alpha"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			path := filepath.Join(t.TempDir(), "flags.yaml")
			mgr := cache.New(notification.NewDispatcher([]notifier.Notifier{rec}), path, slog.New(slog.DiscardHandler))

			mgr.UpdateCache(t.Context(), flagsOf(t, diffBaseYAML), false)
			require.NoError(t, mgr.Close(t.Context()))

			first, err := os.ReadFile(path)
			require.NoError(t, err)

			mgr = cache.New(notification.NewDispatcher([]notifier.Notifier{rec}), path, slog.New(slog.DiscardHandler))
			mgr.UpdateCache(t.Context(), flagsOf(t, diffBaseYAML), false)
			mgr.UpdateCache(t.Context(), flagsOf(t, tt.reloaded), true)
			require.NoError(t, mgr.Close(t.Context()))

			second, err := os.ReadFile(path)
			require.NoError(t, err)

			assert.Equal(t, tt.wantDiffs, rec.diffs)
			assert.Equal(t, tt.wantFileSame, bytes.Equal(first, second), "the persistent file")
		})
	}
}

func swapRules(t *testing.T) string {
	t.Helper()

	const (
		users  = "    - name: users\n      query: key eq \"u1\"\n      variation: on\n"
		others = "    - name: others\n      query: key eq \"u9\"\n      variation: off\n"
	)

	return edited(t, users+others, others+users)
}

// withoutDelta is the base flags without the last flag.
func withoutDelta() string {
	head, _, _ := strings.Cut(diffBaseYAML, "delta:")

	return head
}
