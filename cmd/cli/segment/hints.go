package segment

import (
	"context"
	"errors"
	"strings"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// hinted is an error that also tells the operator what state the segment is in and what to run next. The message of the
// writer errors is shaped for a library ("call Bump"): the command line names its own commands.
type hinted struct {
	err   error
	lines []string
}

func (h *hinted) Error() string { return h.err.Error() + "\n" + strings.Join(h.lines, "\n") }

func (h *hinted) Unwrap() error { return h.err }

// command is a command of this tool for this segment, with the flags that this run was given (the segments file is
// always one of them).
func (s *session) command(verb string) string {
	config := ""
	if s.com.Config != "" {
		config = " --config " + shellQuote(s.com.Config)
	}

	return "semaphore-cli segment " + verb + config + " --segments " + shellQuote(s.com.Segments) +
		" --segment " + shellQuote(s.target.Name)
}

// shellQuote writes a value so that a POSIX shell reads it back as one word: as it is when it holds only characters
// that no shell reads specially, else in single quotes. A single quote of the value is written as: close the quotes,
// a backslash and a quote, open the quotes again.
func shellQuote(value string) string {
	if value != "" && !strings.ContainsFunc(value, needsQuote) {
		return value
	}

	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

// needsQuote tells whether a shell reads the character specially (or may split a word at it).
func needsQuote(char rune) bool {
	switch {
	case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
		return false
	}

	return !strings.ContainsRune("_./:=@-", char)
}

// hint adds to err the state and the next command of each failure of the writer that it holds (also when they are
// joined): a change that was applied in part, a version key or a metadata record that was not written, a lock that was
// not released. Any other error is returned as it is.
func (s *session) hint(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}

	bump := s.command("bump")
	stat := s.command("stat")
	again := "next: run the same command again"

	var lines []string

	if errors.Is(err, segments.ErrPartial) {
		lines = append(lines,
			"state: the change was applied in part, or may have been: the segment may hold some of the ids",
			"next: run the same command again, it finishes the work")
	}

	if errors.Is(err, segments.ErrNotAnnounced) {
		lines = append(lines,
			"state: the members were changed, but the version key was not written: relays have not been told",
			"next: "+bump)
	}

	if errors.Is(err, segments.ErrMetaNotWritten) {
		next := again
		if s.bumpAllowed(ctx) == nil { // bump is named only where it will run: it refuses some states
			next += "; if the members were changed, run: " + bump
		}

		lines = append(lines,
			"state: the metadata record of the segment is not up to date, and the members may be changed", next)
	}

	if errors.Is(err, segments.ErrLockNotReleased) {
		lines = append(lines,
			"state: the members were changed, but the lock of the segment was not released: it ends by its ttl",
			"next: nothing to repair; another writer is refused until the lock ends ("+stat+" shows it)")
	}

	if len(lines) == 0 {
		return err
	}

	return &hinted{err: err, lines: lines}
}
