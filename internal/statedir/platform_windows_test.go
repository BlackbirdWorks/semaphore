//go:build windows

package statedir_test

import (
	"io/fs"
	"syscall"

	"github.com/blackbirdworks/semaphore/internal/statedir"
)

// platformFailures are the errors of Windows that a save tells apart (the numbers of winerror.h).
func platformFailures() []saveFailure {
	return []saveFailure{
		{name: "the disk is full", err: syscall.Errno(112), wantReason: statedir.ReasonNoSpace},
		{name: "the handle disk is full", err: syscall.Errno(39), wantReason: statedir.ReasonNoSpace},
		{name: "the medium is write-protected", err: syscall.Errno(19), wantReason: statedir.ReasonDenied},
	}
}

// modeNote is empty on Windows: the mode bits of a Windows file come from its attributes, not from permissions, so
// a tree image does not compare them.
func modeNote(fs.FileMode) string { return "" }
