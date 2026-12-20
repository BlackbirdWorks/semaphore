package notifier

import (
	"cmp"
	jsonv2 "encoding/json/v2"
	"fmt"
	"slices"
	"strings"

	"github.com/r3labs/diff/v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// ChangesUnavailable labels a notification entry for an update whose changes could not be computed.
const ChangesUnavailable = "Changes could not be computed"

// FieldChange is a single field that changed in a flag, ready to be displayed in a notification.
type FieldChange struct {
	// Path is the dot-separated path of the field that changed.
	Path string
	// From is the readable value before the change, "null" if the field did not exist.
	From string
	// To is the readable value after the change, "null" if the field was removed.
	To string
}

// FlagChanges returns every field that changed between two versions of a flag,
// sorted by path, including fields that were added or removed.
func FlagChanges(before, after any) ([]FieldChange, error) {
	changelog, err := diff.Diff(before, after, diff.AllowTypeMismatch(true))
	if err != nil {
		return nil, fmt.Errorf("impossible to compute flag changes: %w", err)
	}

	changes := make([]FieldChange, 0, len(changelog))
	for _, change := range changelog {
		changes = append(changes, FieldChange{
			Path: strings.Join(change.Path, "."),
			From: ReadableValue(change.From),
			To:   ReadableValue(change.To),
		})
	}

	slices.SortStableFunc(changes, func(a, b FieldChange) int { return cmp.Compare(a.Path, b.Path) })

	return changes, nil
}

// ReadableValue renders a value for humans: JSON for anything JSON can encode,
// so pointers and time internals are not shown, and the Go syntax of the value (%#v) otherwise.
// Characters such as "<" and "&" are kept as typed, not escaped for HTML.
func ReadableValue(value any) string {
	out, err := jsonv2.Marshal(value, jsonkit.Readable())
	if err == nil {
		return string(out)
	}

	// The value is a part of a decoded flag file (YAML, JSON or TOML), a tree of fresh maps, slices and scalars: the
	// decoders cannot make it refer to itself (yaml.v3 refuses an anchor that contains itself), so %#v, which
	// does not stop on a cycle, ends. A pointer inside a struct prints as its address, not its target.
	return fmt.Sprintf("%#v", value)
}
