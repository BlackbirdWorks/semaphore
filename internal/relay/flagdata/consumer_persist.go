package flagdata

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// Generation is a generation of flag data as the cache directory keeps it: the computed document with its
// generation, and the objects it names. It is read-only.
type Generation struct {
	Objects  map[string]GenerationObject
	ETag     string
	Document []byte
	Number   uint64
	Revision uint64
}

// GenerationObject is one object of a [Generation].
type GenerationObject struct {
	Kind     string
	Format   string
	Checksum flagspec.Checksum
	Bytes    []byte
}

// claimHolder is the file that serves a claim and the flag set it serves.
type claimHolder struct {
	file string
	set  string
}

// claimMove is a claim that went from the file of one source to the file of another.
type claimMove struct {
	kind string
	set  string
	from string
	to   string
}

// apply hands the result of a pass to the applier when its content is new, and records the status.
func (c *Consumer) apply(ctx context.Context, res *result, invalid []Problem, now time.Time) {
	prevGen := c.gen
	prevSum := c.sum
	prevRevision := c.revision
	prevCreated := c.created
	prevDates := c.dates

	changed := res.sum != c.sum
	if changed {
		c.gen++
		c.sum = res.sum
		c.revision++
		c.created = now
	}

	// the same flag data with other dates (a file written again with the same bytes): the same generation, the dates of
	// the flag sets move, and no change is announced
	redated := !changed && res.dates != c.dates
	if redated {
		c.revision++
	}

	c.dates = res.dates

	recovered := c.lastLogged != ""
	c.lastLogged = ""

	status := Status{
		Passes:          c.stats.Passes + 1,
		Failures:        c.stats.Failures,
		Generation:      c.gen,
		ContentChecksum: res.sum,
		Objects:         res.objects,
		ObjectCount:     len(res.objects),
		Revision:        c.revision,
		FlagSets:        res.flagSets,
		Flags:           res.flags,
		LastApplied:     now,
		Invalid:         invalid[:min(len(invalid), maxProblems)],
		InvalidCount:    len(invalid),
		Incomplete:      c.incomplete,
		Waiting:         waitingOf(incompleteOf(scopesAsIncomplete(c.waiting))),
		Unread:          c.unread,
		StartTimedOut:   c.timedOut,
		Unconfirmed:     len(c.restored),
		ClaimMoves:      c.claimMoves,
		Ready:           c.pulled,
		SetFiles:        c.setFiles(),
	}

	c.mu.Lock()
	prevStats := c.stats
	status.PassesSeen = prevStats.PassesSeen
	c.stats = status
	c.mu.Unlock()

	c.dispatchApply(ctx, res, changed, redated, func() {
		// Roll back state on panic so a plain retry pass sees the unapplied content and submits it again.
		c.gen = prevGen
		c.sum = prevSum
		c.revision = prevRevision
		c.created = prevCreated
		c.dates = prevDates

		c.mu.Lock()
		prevStats.PassesSeen = c.stats.PassesSeen
		c.stats = prevStats
		c.mu.Unlock()
	})

	if (changed || !c.publicWarned) && len(res.public) > 0 {
		c.publicWarned = true
		c.notePublic(ctx, res.public)
	}

	c.lastRes = res

	if !changed && c.unsaved && c.pulled {
		// the first pull completed and changed nothing: the state that was served is the one to save
		c.persist(ctx, res)
	}

	if c.pulled {
		c.markReady(ctx)
	}

	c.lastInvalid = invalid

	c.noteInvalid(ctx)

	if recovered {
		c.log.LogAttrs(ctx, slog.LevelInfo, "flag data recovered",
			slog.Uint64("generation", c.gen), slog.String("contentChecksum", res.sum))
	}
}

func (c *Consumer) notePublic(ctx context.Context, sets []publicSet) {
	for _, set := range sets {
		c.log.LogAttrs(ctx, slog.LevelWarn, msgPublicSet,
			slog.String("file", set.file), slog.String("flagSet", set.name))
	}
}

func (c *Consumer) dispatchApply(
	ctx context.Context, res *result, changed, redated bool, rollback func(),
) {
	if changed || redated {
		submitted := false
		defer func() {
			if !submitted {
				rollback()
			}
		}()

		c.submit(res)

		submitted = true
	}

	if changed {
		c.persist(ctx, res)
	}
}

// submit hands the content to the applier.
func (c *Consumer) submit(res *result) {
	if c.applier != nil {
		objects := res.content()
		c.handOver(objects)

		c.applier.Submit(&flagruntime.Content{
			Objects: objects, Generation: c.gen, Revision: c.revision,
		})
	}
}

// persist hands the content to the cache directory once the first pull is complete (every source reported, or the bound
// passed): a first generation that a source has not reported would be a partial state. What was held back goes when the
// first pull completes, also when that changes nothing. After it every generation goes, with the restored flag sets
// that no source has confirmed, so a source that stays silent does not lose its cached part.
func (c *Consumer) persist(ctx context.Context, res *result) {
	if c.cfg.OnGeneration == nil {
		return
	}

	if !c.pulled {
		c.unsaved = true

		return
	}

	c.unsaved = true

	doc := &flagspec.Document{
		APIVersion: flagspec.APIVersion, Kind: flagspec.DocumentKindManifest, Channel: Channel,
		Generation: c.gen, Objects: res.objects,
	}

	if !c.created.IsZero() {
		created := c.created
		doc.CreatedAt = &created
	}

	encoded, err := flagspec.Marshal(doc)
	if err != nil {
		return
	}

	objects := make(map[string]GenerationObject, len(res.objects))
	for i := range res.objects {
		obj := &res.objects[i]
		objects[obj.Name] = GenerationObject{
			Kind: obj.Kind, Format: obj.Format, Checksum: obj.Checksum, Bytes: res.bodies[obj.Name],
		}
	}

	err = panicguard.Call(ctx, "flag data persist generation", func() {
		c.cfg.OnGeneration(&Generation{
			ETag: `"` + res.sum + `"`, Document: encoded, Objects: objects, Number: c.gen, Revision: c.revision,
		})
	})
	if err != nil {
		return
	}

	c.unsaved = false
}

// versionOf is what tells two events of one flag set file apart: its marker, and the marker and size of every file that
// it names. Equal versions are equal content.
func versionOf(event *flagsource.Event) string {
	var out strings.Builder

	_, _ = out.WriteString(event.Marker + "\x00" + strconv.Itoa(rankOf(event)) + "\x00" + stamp(event.Modified))

	for i := range event.Files {
		_, _ = out.WriteString(
			"\x00" + event.Files[i].Ref.String() + "\x00" + event.Files[i].Marker + "\x00" +
				strconv.Itoa(len(event.Files[i].Bytes)) + "\x00" + stamp(event.Files[i].Modified),
		)
	}

	for i := range event.Failed {
		_, _ = out.WriteString(
			"\x00!" + event.Failed[i].Ref.String() + "\x00" + string(event.Failed[i].Reason) + "\x00" +
				event.Failed[i].Detail,
		)
	}

	return out.String()
}

// contentOf is the identity of the content of an event: the markers and sizes that versionOf holds, without the rank
// and the modification times. It is empty when the flag set file has no marker.
func contentOf(event *flagsource.Event) string {
	if event.Marker == "" {
		return ""
	}

	var out strings.Builder

	_, _ = out.WriteString(event.Marker)

	for i := range event.Files {
		_, _ = out.WriteString(
			"\x00" + event.Files[i].Ref.String() + "\x00" + event.Files[i].Marker + "\x00" +
				strconv.Itoa(len(event.Files[i].Bytes)),
		)
	}

	for i := range event.Failed {
		_, _ = out.WriteString("\x00!" + event.Failed[i].Ref.String() + "\x00" + string(event.Failed[i].Reason))
	}

	return out.String()
}

// stamp is a modification time as the version of an event holds it.
func stamp(when time.Time) string {
	if when.IsZero() {
		return ""
	}

	return strconv.FormatInt(when.UnixNano(), 10)
}

// noteMoves logs the claims that changed hands while the first pull was open: the file of a later source served them
// until the earlier source loaded. It names the flag set and the files, never a key.
func (c *Consumer) noteMoves(ctx context.Context) {
	// before the first pull is complete a claim that changes hands is the order in which the sources arrived, not a
	// mistake of the operator: it is counted (the status shows it) and not told
	for i := range c.moves {
		if !c.pulled {
			break
		}

		move := &c.moves[i]
		c.log.LogAttrs(ctx, slog.LevelWarn,
			"flag data: a claim moved to the file of an earlier source while the first pull was open",
			slog.String("claim", move.kind), slog.String("flagSet", move.set),
			slog.String("from", move.from), slog.String("to", move.to))
	}

	c.claimMoves += uint64(len(c.moves))
	c.moves = nil
}

// setFiles are the flag set files that a source lists, by the name of their document: what a refresh of one flag set
// needs to find the places to look at.
func (c *Consumer) setFiles() map[string]flagsource.Ref {
	files := make(map[string]flagsource.Ref, len(c.units))

	for ref, unt := range c.units {
		if !unt.ghost {
			files[unt.id] = ref
		}
	}

	return files
}
