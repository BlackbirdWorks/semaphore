//go:build !windows

package statedir_test

import (
	"io/fs"
	"testing"

	"github.com/stretchr/testify/assert"
)

// platformFailures are the errors that only this system has: none on a system with the POSIX errno values only.
func platformFailures() []saveFailure { return nil }

// TestModeNote: the note of a mode tells the permissions and the setuid, setgid and sticky bits apart.
func TestModeNote(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantNote string
		mode     fs.FileMode
	}{
		{name: "private file", mode: 0o600, wantNote: "[-rw-------]"},
		{name: "readable file", mode: 0o644, wantNote: "[-rw-r--r--]"},
		{name: "setuid", mode: 0o755 | fs.ModeSetuid, wantNote: "[urwxr-xr-x]"},
		{name: "setgid", mode: 0o755 | fs.ModeSetgid, wantNote: "[grwxr-xr-x]"},
		{name: "sticky", mode: 0o755 | fs.ModeSticky, wantNote: "[trwxr-xr-x]"},
		{name: "the type bits are not part of the note", mode: 0o700 | fs.ModeDir, wantNote: "[-rwx------]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantNote, modeNote(tt.mode))
		})
	}
}

// modeNote is how a tree image records the permissions of an entry: on systems that have permission bits the image
// compares them, so a save that changes a file's mode without changing its bytes is seen.
func modeNote(mode fs.FileMode) string {
	return "[" + (mode & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)).String() + "]"
}
