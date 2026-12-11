package segment

import (
	"context"
	"errors"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// nextAgain is the next step of a failure that a repeat of the command cures.
const nextAgain = "next: run the same command again"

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

// unreadableLines are the state and the next step of a read of the metadata that failed. The call wrote nothing after
// the failed read. A damaged record is not cured by repeating: bump rewrites it.
func (s *session) unreadableLines(ctx context.Context, err error) []string {
	if errors.Is(err, segments.ErrBadMeta) && s.bumpAllowed(ctx) == nil {
		return []string{
			"state: the metadata record of the segment is damaged: this call wrote nothing after reading it",
			"next: run: " + s.command("bump") + " (it rewrites the record and signals the relays once)",
		}
	}

	return []string{
		"state: the metadata record of the segment could not be read: this call wrote nothing after the failed read",
		nextAgain,
	}
}

// partialLines are the state and next step of a change that was applied in part. A set that filled up half way is not
// cured by running the command again.
func partialLines(partial, tooLarge bool) []string {
	switch {
	case partial && tooLarge:
		return []string{
			"state: the set does not fit in one item of the table, and the change was applied in part: the ids that " +
				"fit before the limit were written (the counts are above)",
			"next: use layout: keys for this segment in the segments file, then run the command again",
		}
	case partial:
		return []string{
			"state: the change was applied in part, or may have been: the segment may hold some of the ids",
			"next: run the same command again, it finishes the work",
		}
	}

	return nil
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
	again := nextAgain

	var lines []string

	tooLarge := errors.Is(err, dynamoproto.ErrSetTooLarge)
	partial := errors.Is(err, segments.ErrPartial)
	lines = append(lines, partialLines(partial, tooLarge)...)

	if errors.Is(err, segments.ErrNotAnnounced) {
		lines = append(lines,
			"state: the members were changed, but the version key was not written: relays have not been told",
			"next: "+bump)
	}

	if errors.Is(err, segments.ErrMetaKeyType) {
		lines = append(lines,
			"state: the metadata key of the segment holds a value that is not a hash: nothing was written",
			"next: check what the key holds, remove it by hand (DEL), then run: "+bump)
	}

	if errors.Is(err, segments.ErrMetaUnreadable) {
		lines = append(lines, s.unreadableLines(ctx, err)...)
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

	if tooLarge && !partial {
		lines = append(
			lines,
			"state: nothing was written: the set does not fit in one item of the table",
			"next: use layout: keys for this segment in the segments file (one item for each member), then import again",
		)
	}

	if len(lines) == 0 {
		return err
	}

	return &hinted{err: err, lines: lines}
}
