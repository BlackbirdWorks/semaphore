package flagdata

import (
	"context"
	"log/slog"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

func isInvalidKind(kind ProblemKind) bool {
	return kind == ProblemInvalid || kind == ProblemInvalidKeys
}

// problemKey is what tells a problem of a flag set file apart for the log: the file and the kind of the problem. For
// invalid content the words of the reason are part of it, never the content of the file: a tool that rewrites the file
// on every cycle (a stamp, a counter) with the same rule broken is one problem, told once; another rule broken, or
// another wording of the problem, is told once more.
func problemKey(prob *Problem) string {
	key := prob.File + "\x00" + string(prob.Kind)
	if isInvalidKind(prob.Kind) {
		key += "\x00" + prob.Reason
	}

	return key
}

// noteInvalid tells what is wrong with the flag set files, once, and only against a complete read: nothing is told
// before the first pull is complete, and the files of a place that is not complete are not judged (what was told about
// them stays as it is). A problem that is still there is not told again; one that changed its kind, or its content, or
// that cleared in a complete pass and came back is.
//
// The rule that keeps the log short: at most [maxProblems] files are named at any moment (named and still there). A
// problem past that is not named and not recorded as told: it is counted, and named in the first pass that finds a
// free slot, which happens only when a named problem has cleared. An unchanged pass therefore names nothing new. The
// count of the files that are not named is written as one summary record, again only when that count changes (never
// for zero). The status shows its problems at every moment: only the log waits.
func (c *Consumer) noteInvalid(ctx context.Context) {
	if !c.pulled {
		return
	}

	next := c.keepHeld(c.loggedInval, len(c.lastInvalid))
	settling := c.keepHeld(c.settling, len(c.lastInvalid))

	var fresh []*Problem

	for i := range c.lastInvalid {
		prob := &c.lastInvalid[i]
		if c.isHeld(prob.File) {
			continue
		}

		key := problemKey(prob)
		if _, told := c.loggedInval[key]; told {
			next[key] = struct{}{}

			continue
		}

		// an invalid file is told when a second complete pass finds the same problem in it, whatever its content:
		// tools write the flag set file and its flag files one after the other, and a pass between the two writes is
		// no reason to tell
		if c.stillSettling(prob, key, settling) {
			continue
		}

		fresh = append(fresh, prob)
	}

	c.keepToldInvalid(next)

	var more int

	for _, prob := range fresh {
		if len(next) >= maxProblems {
			more++

			continue
		}

		next[problemKey(prob)] = struct{}{}

		c.tellProblem(ctx, prob)
	}

	if more > 0 && more != c.lastMore {
		c.log.LogAttrs(ctx, slog.LevelWarn, msgMoreNotUsable,
			slog.Int("more", more), slog.Int("named", len(next)), slog.Int("statusLists", maxProblems))
	}

	c.lastMore = more
	c.noteSetsValidAgain(ctx, next)
	c.loggedInval = next
	c.settling = settling

	c.noteRecoveredFiles(ctx)
}

// keepToldInvalid keeps the told marker of an invalid file that has another problem in this pass (it cannot be read
// for one pass): the marker goes when the file is valid or gone, so the recovery is told.
func (c *Consumer) keepToldInvalid(next map[string]struct{}) {
	for key := range c.loggedInval {
		file, rest, _ := strings.Cut(key, "\x00")
		if kind, _, _ := strings.Cut(rest, "\x00"); !isInvalidKind(ProblemKind(kind)) {
			continue
		}

		if !c.hasInvalid(file) || c.hasInvalidKind(file) {
			continue
		}

		next[key] = struct{}{}
	}
}

func (c *Consumer) hasInvalidKind(file string) bool {
	return slices.ContainsFunc(c.lastInvalid, func(p Problem) bool {
		return p.File == file && isInvalidKind(p.Kind)
	})
}

// keepHeld copies the entries of the files in a place that is not complete: they are not judged, what was known about
// them stays.
func (c *Consumer) keepHeld(from map[string]struct{}, size int) map[string]struct{} {
	out := make(map[string]struct{}, size)

	for key := range from {
		if file, _, _ := strings.Cut(key, "\x00"); c.isHeld(file) {
			out[key] = struct{}{}
		}
	}

	return out
}

// stillSettling records that this pass saw the problem (invalid content, or a flag file that is missing from a flag set
// file that was read), and says whether that is the first pass that did: then it is not told yet. ProblemInvalidKeys
// (like ProblemLost) is never held back.
func (c *Consumer) stillSettling(prob *Problem, key string, settling map[string]struct{}) bool {
	if prob.Kind != ProblemInvalid && (prob.Kind != ProblemMissing || !prob.settles()) {
		return false
	}

	_, seen := c.settling[key]
	settling[key] = struct{}{}

	return !seen
}

// noteSetsValidAgain tells, once, that a flag set file that was told invalid is valid now: its content was fixed. A
// file that left, or that is in a place that is not complete, is not told.
func (c *Consumer) noteSetsValidAgain(ctx context.Context, next map[string]struct{}) {
	for key := range c.loggedInval {
		file, rest, _ := strings.Cut(key, "\x00")

		kind, _, _ := strings.Cut(rest, "\x00")
		if !isInvalidKind(ProblemKind(kind)) && kind != string(ProblemMissing) {
			continue
		}

		if _, still := next[key]; still || c.isHeld(file) {
			continue
		}

		if !c.hasInvalid(file) && c.hasUnit(file) {
			c.log.LogAttrs(ctx, slog.LevelInfo, msgSetValid, slog.String("file", file))
		}
	}
}

func (c *Consumer) hasInvalid(file string) bool {
	return slices.ContainsFunc(c.lastInvalid, func(p Problem) bool { return p.File == file })
}

func (c *Consumer) hasUnit(file string) bool {
	for _, unt := range c.units {
		if unt.label == file {
			return true
		}
	}

	return false
}

// noteRecoveredFiles tells, once, that a file of a flag set does not fall back to its last good content any more: it
// loads again, or it left the flag set file. The failing ones are told, once, as problems of the flag set.
func (c *Consumer) noteRecoveredFiles(ctx context.Context) {
	now := map[string]flagsource.Ref{}

	told := make(map[string]struct{}, len(c.loggedInval))
	for key := range c.loggedInval {
		file, _, _ := strings.Cut(key, "\x00")
		told[file] = struct{}{}
	}

	// only a problem that was told can be told as recovered: one that is still settling, or past the named ones, is not
	for ref, unt := range c.units {
		for i := range unt.fileProblems {
			if _, ok := told[unt.fileProblems[i].File]; ok {
				now[unt.fileProblems[i].File] = ref
			}
		}
	}

	for file, ref := range c.failingFiles {
		if _, still := now[file]; still {
			continue
		}

		// a flag set file that is not built now (it cannot be read as a whole) has no details of its files: a file that
		// was failing is not well because of that, and stays failing until a version reads it or drops it
		if unt, held := c.units[ref]; held && unt.cur == nil {
			now[file] = ref

			continue
		}

		c.log.LogAttrs(ctx, slog.LevelInfo, msgFileRecovered, slog.String("file", file))
	}

	c.failingFiles = now
}

// tellProblem writes the record of one flag set file that is not usable.
func (c *Consumer) tellProblem(ctx context.Context, prob *Problem) {
	attrs := []slog.Attr{
		slog.String("file", prob.File),
		slog.String("reason", prob.Reason),
		slog.Bool("keptPrevious", prob.KeptPrevious),
		slog.String("serving", servingOf(prob)),
	}

	for _, unt := range c.units {
		if ownedBy(prob.File, unt.label) && unt.claims != nil && unt.claims.name != "" {
			attrs = append(attrs, slog.String("flagSet", unt.claims.name))
		}
	}

	if prob.Kind == ProblemLost {
		// two files claim one name, API key or public flag key: one of them is the mistake, and it is loud
		c.log.LogAttrs(ctx, slog.LevelError, msgLostClaim, attrs...)

		return
	}

	if prob.Kind == ProblemInvalidKeys {
		// invalid, missing or conflicting API keys never become public, and are loud at once
		c.log.LogAttrs(ctx, slog.LevelError, msgNotUsable, attrs...)

		return
	}

	c.log.LogAttrs(ctx, slog.LevelWarn, msgNotUsable, attrs...)
}
