package corehttp

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// The states of a resource in /info and in the metrics. A flag set that serves without a problem is "ready".
const (
	resourceReady    = "ready"
	resourceDegraded = "degraded"
	resourcePending  = "pending"
)

// Resource kinds of the resource metrics.
const (
	kindFlagSet = "flagset"
	kindObject  = "object"
	// kindDynamicSegment counts the dynamic segment definitions of the flag sets, by state.
	kindDynamicSegment = "dynamicSegment"
	// kindUnresolvedSegment counts the segment names that flags use and no segments object defines, in the one state
	// stateUnresolved.
	kindUnresolvedSegment = "unresolvedSegment"
	stateUnresolved       = "unresolved"
	// The states of a dynamic segment: served as defined, or rejected because the connections cannot serve it.
	stateValid    = "valid"
	stateRejected = "rejected"
)

// unhealthy is a resource that is not ready.
type unhealthy struct {
	name  string
	state string
}

// summary is what the probes and the metrics need of one status tree. It is computed once per runtime, when the
// first reader meets it, never per scrape or per request.
type summary struct {
	// oldestNotOK is when the oldest object that is not ok left that state; zero when every object is ok.
	oldestNotOK time.Time
	// oldestNotOKAt is the elapsed-time mark of oldestNotOK.
	oldestNotOKAt clock.Mark
	flagSets      map[string]int
	objects       map[string]int
	// rejected counts the rejected flags present in the objects, by reason (kept, dropped).
	rejected      map[string]int
	dynamic       map[string]int
	unknownFields map[string]int
	badSets       []unhealthy
	badObject     []unhealthy
	// encodedBytes is the size of the stored variation encodings of the flags objects of the generation, each object
	// counted once.
	encodedBytes int
}

// summaries caches the summary of the runtime that was last read. A new runtime is a new pointer, so the cache
// needs no invalidation.
type summaries struct {
	last atomic.Pointer[cachedSummary]
	// build serialises the construction: readers that miss together wait for one build (single flight).
	build sync.Mutex
	// computed counts the summaries made; the collector exports it, so a scrape that makes one shows.
	computed atomic.Uint64
}

type cachedSummary struct {
	status *flagruntime.Status
	sum    *summary
}

// addObjects counts the objects by state and the rejected flags, and notes the objects that are not ok.
func (sum *summary) addObjects(objects map[string]*flagruntime.ObjectStatus) {
	for name, obj := range objects {
		state := string(obj.State)
		sum.objects[state]++
		sum.unknownFields[obj.Kind] += obj.UnknownFields
		sum.encodedBytes += obj.EncodedBytes

		for _, rej := range obj.Rejected {
			if rej.Kept {
				sum.rejected[relaycore.RejectedKept]++
			} else {
				sum.rejected[relaycore.RejectedDropped]++
			}
		}

		if obj.State != flagruntime.ObjectOK {
			if olderNotOK(obj, sum) {
				sum.oldestNotOK, sum.oldestNotOKAt = obj.Since, obj.SinceAt
			}

			sum.badObject = append(sum.badObject, unhealthy{name: name, state: state})
		}
	}
}

// olderNotOK tells if obj, which is not ok, has been so for longer than the oldest one noted so far. The age that the
// metric reports is the elapsed time since the mark, so the marks decide, not the dates (a step of the system clock
// between two objects must not change the choice). An object with a mark is older than one without (only a status
// written by hand has none); two objects without a mark are compared by their dates.
func olderNotOK(obj *flagruntime.ObjectStatus, sum *summary) bool {
	if obj.Since.IsZero() {
		return false
	}

	switch {
	case sum.oldestNotOK.IsZero():
		return true
	case obj.SinceAt.IsZero() != sum.oldestNotOKAt.IsZero():
		return !obj.SinceAt.IsZero()
	case obj.SinceAt.IsZero():
		return clock.Since(obj.SinceAt) > clock.Since(sum.oldestNotOKAt)
	default:
		return clock.Since(obj.SinceAt) > clock.Since(sum.oldestNotOKAt)
	}
}

func (c *summaries) of(status *flagruntime.Status) *summary {
	if status == nil {
		return &summary{
			flagSets:      map[string]int{},
			objects:       map[string]int{},
			rejected:      map[string]int{},
			dynamic:       map[string]int{},
			unknownFields: map[string]int{},
		}
	}

	if cached := c.last.Load(); cached != nil && cached.status == status {
		return cached.sum
	}

	c.build.Lock()
	defer c.build.Unlock()

	// a reader that waited finds the summary the first one made
	if cached := c.last.Load(); cached != nil && cached.status == status {
		return cached.sum
	}

	c.computed.Add(1)

	sum := &summary{
		flagSets:      map[string]int{},
		objects:       map[string]int{},
		rejected:      map[string]int{},
		dynamic:       map[string]int{},
		unknownFields: map[string]int{},
	}

	for name, set := range status.FlagSets {
		state := setLabel(set.State)
		sum.flagSets[state]++

		if set.Segments != nil {
			sum.dynamic[stateValid] += set.Segments.Dynamic - set.Segments.RejectedDefinitions
			sum.dynamic[stateRejected] += set.Segments.RejectedDefinitions
			sum.dynamic[stateUnresolved] += set.Segments.Unresolved
		}

		if state != resourceReady {
			sum.badSets = append(sum.badSets, unhealthy{name: name, state: state})
		}
	}

	sum.addObjects(status.Objects)

	byName := func(a, b unhealthy) int {
		if a.name < b.name {
			return -1
		}

		if a.name > b.name {
			return 1
		}

		return 0
	}
	slices.SortFunc(sum.badSets, byName)
	slices.SortFunc(sum.badObject, byName)

	c.last.Store(&cachedSummary{status: status, sum: sum})

	return sum
}

// setLabel maps the state of a flag set of the runtime to the state of #5: serving is ready.
func setLabel(state flagruntime.SetState) string {
	switch state {
	case flagruntime.StateServing:
		return resourceReady
	case flagruntime.StatePending:
		return resourcePending
	case flagruntime.StateDegraded, flagruntime.StateWithdrawn:
	}

	return resourceDegraded
}
