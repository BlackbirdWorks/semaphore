// Package reloadstats counts the rounds of the reconcile engine of a relay core by outcome and keeps the last ones.
package reloadstats

import (
	"maps"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Stats counts the rounds of the engine (the bootstrap round, every manifest generation and every reload of
// the file) by outcome, and keeps the last ones.
type Stats struct {
	// LastRound is the most recent round of any outcome; nil before the first one.
	LastRound *RoundSummary `json:"lastRound,omitempty"`
	// LastApplied is the most recent applied round; nil when none was applied.
	LastApplied *RoundSummary `json:"lastApplied,omitempty"`
	// LastRejected is the most recent rejected round, kept until a later applied round supersedes it; nil then.
	LastRejected *RoundSummary `json:"lastRejected,omitempty"`
	// LastSuccess is the time of the last applied round, zero when none was applied.
	LastSuccess time.Time `json:"lastSuccess"`
	// FlagsRejected counts the flags rejected at load by what happened to them (RejectedKept, RejectedDropped). A
	// rejected flag counts once, in the applied round whose content brought the rejection (a new object checksum
	// or a flag that was not rejected before); a poll or a generation that leaves it as it was counts nothing.
	FlagsRejected map[string]uint64 `json:"flagsRejected"`
	// Applied, Rejected and Ignored count the rounds by outcome.
	Applied  uint64 `json:"applied"`
	Rejected uint64 `json:"rejected"`
	Ignored  uint64 `json:"ignored"`
}

// RoundSummary is one round of the engine, without its free text: the outcome and the stable code, the generation
// the round was about, and when it ended.
type RoundSummary struct {
	At         time.Time `json:"at"`
	Outcome    string    `json:"outcome"`
	Code       string    `json:"code"`
	Generation uint64    `json:"generation"`
}

// The reasons of semaphore_flag_rejected_total: a flag that failed validation either keeps the definition it had
// (last known good) or, with none to fall back on, is dropped. They are the whole set; the flag set is no label.
const (
	RejectedKept    = "kept"
	RejectedDropped = "dropped"
)

// rejection identifies a rejected flag of one version of an object.
type rejection struct{ object, checksum, flag string }

// Counter keeps the [Stats]; the engine goroutine writes, Status reads.
type Counter struct {
	// seen are the rejections of the content that runs, to count only the new ones; the engine goroutine only.
	seen  map[rejection]struct{}
	stats Stats
	mu    sync.Mutex
}

// Record counts the round of res and keeps it as the last one of its outcome.
func (r *Counter) Record(res *flagruntime.RoundResult) {
	now := clock.Now().UTC()
	round := &RoundSummary{At: now, Outcome: string(res.Outcome), Code: res.Code, Generation: res.Generation}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.stats.LastRound = round

	switch res.Outcome {
	case flagruntime.OutcomeApplied:
		r.stats.LastSuccess = now
		r.stats.LastApplied = round
		r.stats.LastRejected = nil
		r.stats.Applied++
	case flagruntime.OutcomeRejected:
		r.stats.LastRejected = round
		r.stats.Rejected++
	case flagruntime.OutcomeIgnored:
		r.stats.Ignored++
	}
}

// RecordRejected counts the flags that the round of res rejected, when it stored content.
func (r *Counter) RecordRejected(res *flagruntime.RoundResult, objects map[string]*flagruntime.ObjectStatus) {
	if res.Outcome != flagruntime.OutcomeApplied || !res.ContentApplied {
		return
	}

	added := r.countRejected(objects)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.stats.FlagsRejected == nil {
		r.stats.FlagsRejected = map[string]uint64{}
	}

	for reason, n := range added {
		r.stats.FlagsRejected[reason] += n
	}
}

// Snapshot returns a copy; the summaries it points to are never changed.
func (r *Counter) Snapshot() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := r.stats
	out.FlagsRejected = maps.Clone(r.stats.FlagsRejected)

	return out
}

// countRejected counts the rejected flags of the objects that were not rejected in the previous content.
func (r *Counter) countRejected(objects map[string]*flagruntime.ObjectStatus) map[string]uint64 {
	added := map[string]uint64{}
	now := make(map[rejection]struct{}, len(r.seen))

	for _, obj := range objects {
		for _, rej := range obj.Rejected {
			key := rejection{object: obj.Name, checksum: obj.Checksum, flag: rej.Flag}
			now[key] = struct{}{}

			if _, known := r.seen[key]; known {
				continue
			}

			if rej.Kept {
				added[RejectedKept]++
			} else {
				added[RejectedDropped]++
			}
		}
	}

	r.seen = now

	return added
}
