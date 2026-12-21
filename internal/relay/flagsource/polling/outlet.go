package polling

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	offerSkip  offerVerdict = iota // the lane is not the owner, or the state was sent already
	offerSend                      // the state goes out
	offerStale                     // the pass read it before a newer state went out: it reads again
)

// outlet is where the passes of the lanes send what they read.
type outlet interface {
	// send delivers what one pass of a lane read: its offers (the states of the flag set files it reads) and its end.
	send(ctx context.Context, from *lane, res *passResult) error
	// failed tells that a pass of the lane failed before it found anything to say.
	failed(ctx context.Context, from *lane)
}

// sentFile is what the outlet knows of a flag set file: the lane that sent its last state, the signature of that state
// (the version it stands for), the value of the counter after the send, and whether a [flagsource.KindSet] version was
// sent to the consumer and has not gone since.
type sentFile struct {
	from   *lane
	sig    string
	seq    uint64
	served bool
}

// offerVerdict is what the outlet decides about an offer.
type offerVerdict int

// direct sends the states of a pass as they are: the pass of [Source.Poll] looks at every place and owns every file.
type direct struct {
	out chan<- flagsource.Event
}

// laneView is what a lane said at the end of its last pass: the flag set files it found, and the places it could not
// list or read.
type laneView struct {
	present []flagsource.Ref
	// named are the flag set files that a source of the lane names and that another source owns: the lane does not read
	// them, and does not say that they exist.
	named        []flagsource.Ref
	incomplete   []flagsource.Incomplete
	ignored      []string
	ignoredCount int
	// failed tells that the last pass of the lane failed: its place is incomplete, whatever it found before.
	failed bool
	// stamp is the number of states the outlet had sent when that pass started.
	stamp uint64
}

// merged sends what the lanes read on one channel. Each lane says what it found in its own places; the end of a pass
// that goes out is the view of all lanes together: the flag set files that every lane found, and every place that is
// not known to be complete (a lane that failed or has not ended its first pass). The consumer takes it for the end of a
// pass, and so never removes the flag sets of a place whose lane did not report.
//
// The states of a flag set file, whatever [Source.SetSources] and [Source.SetDefault] do and however the lanes are
// timed. The lanes keep no memory of what they sent: at the end of a pass a lane offers the state of every flag set
// file it reads, and the outlet decides, one offer at a time, under emitMu (no state goes out between the decision and
// the send):
//   - Ownership: the offer is taken only from the lane that owns the file now, the one of the first source (in the
//     order of the sources now) that contains it, and only when it was built with the rank that the file has now. The
//     offer of any other lane is ignored: a lane that becomes the owner, or whose rank changes, reads again at once
//     (a change of the sources wakes every lane), so its next pass is taken.
//   - Never twice: a state with the signature of the last one sent for the file is not sent again, whichever lane sent
//     it. A different one is always sent, so a file that moves between lanes and goes back to an earlier content is
//     sent.
//   - Never older: a pass notes the counter of the states sent when it starts. An offer of a pass that started before
//     the last state that another lane sent for the file may hold a version older than that state, so it is ignored and
//     the lane reads again (one more pass: that pass starts after the send).
//   - Gone: a flag set file that was sent is gone, once, when the lane that owns it can say so and does not list it
//     (see [Source.takenOver]; what another lane listed earlier does not count); the outlet then forgets the file.
//
// The send holds emitMu while it waits for the consumer: a slow consumer holds the lanes back, and nothing is lost or
// reordered. This cannot deadlock: the consumer never calls into the source from its receive loop, and the wait ends
// with the context of the lane.
type merged struct {
	src *Source
	out chan<- flagsource.Event
}

func (d *direct) send(ctx context.Context, from *lane, res *passResult) error {
	src := from.Source

	src.emitMu.Lock()
	defer src.emitMu.Unlock()

	for i := range res.offers {
		if rec := src.files[res.offers[i].event.Set]; rec != nil && rec.sig == res.offers[i].sig {
			continue
		}

		err := deliver(ctx, d.out, &res.offers[i].event)
		if err != nil {
			return err
		}

		src.note(from, &res.offers[i])

		res.changed++
	}

	var gone []flagsource.Ref

	for ref := range src.files {
		if !slices.Contains(res.end.Present, ref) && !inIncomplete(res.end.Incomplete, ref) {
			gone = append(gone, ref)
		}
	}

	err := sendGone(ctx, d.out, src, gone)
	if err != nil {
		return err
	}

	return from.deliverEnd(ctx, d.out, &res.end)
}

func (*direct) failed(context.Context, *lane) {}

func (m *merged) send(ctx context.Context, from *lane, res *passResult) error {
	src := m.src

	src.emitMu.Lock()
	defer src.emitMu.Unlock()

	cause := ctx.Err()
	if cause != nil {
		return fmt.Errorf("send: %w", cause)
	}

	end := &res.end
	src.views[from.key] = &laneView{
		present: end.Present, named: from.named, incomplete: end.Incomplete, ignored: end.Ignored,
		ignoredCount: end.IgnoredCount, stamp: res.stamp,
	}

	for i := range res.offers {
		switch src.admit(from, &res.offers[i], res.stamp) {
		case offerSend:
			err := deliver(ctx, m.out, &res.offers[i].event)
			if err != nil {
				return err
			}

			src.note(from, &res.offers[i])

			res.changed++
		case offerStale:
			from.wake()
		case offerSkip:
		}
	}

	err := m.sendGone(ctx)
	if err != nil {
		return err
	}

	view := src.view()

	return from.deliverEnd(ctx, m.out, &view)
}

// failed marks the place of the lane as incomplete and says it at once by sending the end of a pass: the consumer
// knows the flag sets of the lane and keeps them, and shows the place as incomplete. A lane that fails again and again
// sends one view; it sends another when its next pass ends. A lane that never ended a pass reports too: its first look
// has ended, with a failure, so the start does not wait for it any more (it is incomplete, and has no flag sets yet).
func (m *merged) failed(ctx context.Context, from *lane) {
	m.src.emitMu.Lock()
	defer m.src.emitMu.Unlock()

	view := m.src.views[from.key]
	if view == nil {
		view = &laneView{}
		m.src.views[from.key] = view
	}

	if view.failed {
		return
	}

	view.failed = true

	end := m.src.view()
	//nolint:errcheck // deliverEnd only fails on context cancellation during shutdown
	_ = from.deliverEnd(ctx, m.out, &end)
}

// sendGone sends the flag set files that were sent and that nothing holds any more, and forgets them. The caller holds
// emitMu.
func (m *merged) sendGone(ctx context.Context) error {
	var gone []flagsource.Ref

	for ref := range m.src.files {
		if !m.src.takenOver(ref) {
			gone = append(gone, ref)
		}
	}

	return sendGone(ctx, m.out, m.src, gone)
}

// sendGone sends the Gone event of each flag set file, in key order, and forgets what was sent of it.
func sendGone(ctx context.Context, out chan<- flagsource.Event, src *Source, gone []flagsource.Ref) error {
	slices.SortFunc(gone, func(a, b flagsource.Ref) int { return strings.Compare(a.String(), b.String()) })

	for _, ref := range gone {
		err := deliver(ctx, out, &flagsource.Event{Kind: flagsource.KindGone, Set: ref})
		if err != nil {
			return err
		}

		src.mu.Lock()
		delete(src.files, ref)
		src.mu.Unlock()
	}

	return nil
}

func deliver(ctx context.Context, out chan<- flagsource.Event, event *flagsource.Event) error {
	select {
	case out <- *event:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("send: %w", ctx.Err())
	}
}

// deliverEnd sends the end of a pass and counts it in [flagsource.Stats].Reports once the consumer has it: the count is
// what a caller that asked for a pass waits for, whether the pass worked or failed. The caller holds emitMu, and every
// end goes out through here, so the sends and the counts happen in one order: a count of N says that N ends were sent,
// the consumer handles them in that order, and a caller that waits for N ends waits for its own, whichever lane it
// came from. The consumer counts an end as seen only after it handled it (see Consumer.Await).
func (s *Source) deliverEnd(ctx context.Context, out chan<- flagsource.Event, event *flagsource.Event) error {
	err := deliver(ctx, out, event)
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.stats.Reports++
	s.mu.Unlock()

	return nil
}

// admit decides about the offer of a lane. The caller holds emitMu.
func (s *Source) admit(from *lane, one *offer, stamp uint64) offerVerdict {
	rec := s.files[one.event.Set]
	key, rank := s.ownerOf(one.event.Set)

	switch {
	case key != from.key || rank != one.rank:
		return offerSkip
	case rec == nil:
		return offerSend
	case rec.sig == one.sig:
		return offerSkip
	case rec.from != from && rec.seq > stamp:
		return offerStale
	}

	return offerSend
}

// note records a state that went out. The caller holds emitMu.
func (s *Source) note(from *lane, one *offer) {
	event := &one.event

	s.mu.Lock()
	defer s.mu.Unlock()

	rec := s.files[event.Set]
	if rec == nil {
		rec = &sentFile{}
		s.files[event.Set] = rec
	}

	rec.from, rec.sig, rec.seq = from, one.sig, s.seq.Add(1)

	if event.Kind == flagsource.KindSet {
		rec.served = true
	}
}

// forgetFiles drops what was sent of every flag set file. The caller holds emitMu.
func (s *Source) forgetFiles() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.files = map[flagsource.Ref]*sentFile{}
}

// sentBefore tells whether a [flagsource.KindSet] version of the flag set file was sent and the file has not gone
// since: any [flagsource.KindUnreadable] of a file that was never served is not one.
func (s *Source) sentBefore(ref flagsource.Ref) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec := s.files[ref]

	return rec != nil && rec.served
}

// ownerOf is the key of the lane that owns the flag set file now, and the rank of the file: the position of the first
// source that contains it (the rank of the bootstrap file's flag set is 0, and its lane is the owner while the file has
// one). The key is empty when no place holds the file.
func (s *Source) ownerOf(ref flagsource.Ref) (string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.ownerLocked(ref)
}

func (s *Source) ownerLocked(ref flagsource.Ref) (string, int) {
	if ref == flagsource.BootstrapRef() {
		if s.def == nil {
			return "", 0
		}

		return defaultLaneKey, 0
	}

	for idx, spec := range s.sources {
		if contains(spec, ref) {
			return laneKeyOf(spec), idx + 1
		}
	}

	return "", 0
}

// takenOver tells whether the flag set file may still exist, so that it is not gone: the lane that owns it lists it, or
// cannot say yet (it has not ended a pass, or failed, or could not list the place of the file, or still says that
// another lane owns it, or looked before the places changed). The owner decides: what another lane listed earlier does
// not keep the file when the owner has looked, after the last change of the places, and does not find it (a lane that
// hangs would keep a deleted file for ever). When no source contains the file, a lane that lists it keeps it. The
// caller holds emitMu.
func (s *Source) takenOver(ref flagsource.Ref) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	key, _ := s.ownerLocked(ref)
	if key == "" {
		return s.listedByAny(ref)
	}

	return !s.ownerSaysAbsent(key, ref)
}

// ownerSaysAbsent tells whether the lane that owns the flag set file has looked, after the last change of the places,
// and does not find the file: it can say that the file is not there. The caller holds emitMu and mu.
func (s *Source) ownerSaysAbsent(key string, ref flagsource.Ref) bool {
	if s.lanes[key] == nil {
		return false
	}

	view, known := s.views[key]
	if !known || view.failed || slices.Contains(view.named, ref) ||
		slices.ContainsFunc(view.incomplete, func(inc flagsource.Incomplete) bool { return inc.Scope.Contains(ref) }) {
		return false
	}

	// the owner looked before the places changed: what it saw is old. (Another lane decides to send a file only while it
	// owns it, so a send that the owner's pass did not see comes before a change of the places, and this covers it. The
	// send can end after the change, as note runs after deliver, which waits for the consumer: the lane's own view then
	// lists the file.)
	return view.stamp >= s.shaped && !slices.Contains(view.present, ref)
}

// listedByAny tells whether a lane lists the flag set file. The caller holds emitMu and mu.
func (s *Source) listedByAny(ref flagsource.Ref) bool {
	for _, view := range s.views {
		if slices.Contains(view.present, ref) {
			return true
		}
	}

	return false
}

// view is the end of a pass as the lanes say it together. The caller holds emitMu.
func (s *Source) view() flagsource.Event {
	s.mu.Lock()
	lanes := s.sortedLanes()
	s.mu.Unlock()

	event := flagsource.Event{Kind: flagsource.KindPass}
	// a file that its owner looked for and did not find is not present, whatever the old view of a lane that hangs says
	present := func(refs []flagsource.Ref) []flagsource.Ref {
		s.mu.Lock()
		defer s.mu.Unlock()

		return slices.DeleteFunc(slices.Clone(refs), func(ref flagsource.Ref) bool {
			key, _ := s.ownerLocked(ref)

			return key != "" && s.ownerSaysAbsent(key, ref)
		})
	}

	for _, one := range lanes {
		seen, known := s.views[one.key]

		switch {
		case !known:
			if one.scope != (flagsource.Scope{}) {
				event.Waiting = append(event.Waiting, one.scope)
				event.Incomplete = append(event.Incomplete, flagsource.Incomplete{
					Scope: one.scope, Reason: flagsource.ReasonUnavailable,
					Detail: "the first look at the place has not ended",
				})
			}

			continue
		case seen.failed:
			event.Incomplete = append(event.Incomplete, flagsource.Incomplete{
				Scope: one.scope, Reason: flagsource.ReasonUnavailable, Detail: "the last pass of the place failed",
			})
		}

		event.Present = append(event.Present, present(seen.present)...)
		event.Present = append(event.Present, seen.named...)
		event.Incomplete = append(event.Incomplete, seen.incomplete...)
		event.Ignored = append(event.Ignored, seen.ignored...)
		event.IgnoredCount += seen.ignoredCount
	}

	// a flag set file that was sent and is not gone is present, whatever the lanes said last
	for ref := range s.files {
		event.Present = append(event.Present, ref)
	}

	event.Present = slices.Compact(sortedRefs(event.Present))
	event.Ignored = event.Ignored[:min(len(event.Ignored), flagsource.MaxIgnored)]

	return event
}

// retire ends the part of a lane that was stopped (its place is not looked at any more): the flag set files that no
// other lane holds are gone.
func (s *Source) retire(ctx context.Context, gone *lane, out *merged) {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()

	delete(s.views, gone.key)

	err := out.sendGone(ctx)
	if err != nil {
		return
	}

	end := s.view()
	//nolint:errcheck // deliverEnd only fails on context cancellation during shutdown
	_ = s.deliverEnd(ctx, out.out, &end)
}
