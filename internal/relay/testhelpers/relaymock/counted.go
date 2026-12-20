package relaymock

import (
	"slices"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// Counted is an [Engine] that counts on series of its own, as the flag sets of the relay do: it holds the flags that
// are named in Held, takes the count of them and records it, and leaves the others to the caller (the count by name).
type Counted struct {
	Engine

	// log is shared by the copies of the value: what the handler counted on the series.
	log *countLog
	// Held are the flags the flag set resolved a series for.
	Held []string
}

type countLog struct {
	evaluations []string
	bulk        []string
	usage       []string
	mu          sync.Mutex
}

// NewCounted returns the engine with counters for the held flags.
func NewCounted(engine Engine, held ...string) *Counted {
	return &Counted{Engine: engine, Held: held, log: &countLog{}}
}

// Capabilities implements [service.FlagSet]: the capabilities of the engine, and the counters.
func (c *Counted) Capabilities() service.FlagSetCapabilities {
	caps := c.Engine.Capabilities()
	caps.Counters = c
	caps.Usage = c

	return caps
}

// UsageAll is what [Counted.Usage] holds for an answer of every flag.
const UsageAll = "*"

// CountUsage implements [service.UsageCounter]: it takes the flags that are held, and records them.
func (c *Counted) CountUsage(flagKey string) bool {
	if !slices.Contains(c.Held, flagKey) {
		return false
	}

	c.log.mu.Lock()
	defer c.log.mu.Unlock()

	c.log.usage = append(c.log.usage, flagKey)

	return true
}

// CountUsageList implements [service.UsageCounter]: it records the listed flags, or [UsageAll] for an empty list.
func (c *Counted) CountUsageList(flagKeys []string) {
	c.log.mu.Lock()
	defer c.log.mu.Unlock()

	if len(flagKeys) == 0 {
		c.log.usage = append(c.log.usage, UsageAll)

		return
	}

	c.log.usage = append(c.log.usage, flagKeys...)
}

// Usage are the flags counted as used by the answers, in order.
func (c *Counted) Usage() []string {
	c.log.mu.Lock()
	defer c.log.mu.Unlock()

	return slices.Clone(c.log.usage)
}

// CountEvaluation implements [service.FlagCounter].
func (c *Counted) CountEvaluation(flagKey string) bool {
	if !slices.Contains(c.Held, flagKey) {
		return false
	}

	c.log.mu.Lock()
	defer c.log.mu.Unlock()

	c.log.evaluations = append(c.log.evaluations, flagKey)

	return true
}

// CountBulk implements [service.FlagCounter].
func (c *Counted) CountBulk(flagKey string) bool {
	if !slices.Contains(c.Held, flagKey) {
		return false
	}

	c.log.mu.Lock()
	defer c.log.mu.Unlock()

	c.log.bulk = append(c.log.bulk, flagKey)

	return true
}

// Evaluations are the flags counted as single evaluations, in order.
func (c *Counted) Evaluations() []string {
	c.log.mu.Lock()
	defer c.log.mu.Unlock()

	return slices.Clone(c.log.evaluations)
}

// Bulk are the flags counted in bulk evaluations, sorted.
func (c *Counted) Bulk() []string {
	c.log.mu.Lock()
	defer c.log.mu.Unlock()

	return slices.Sorted(slices.Values(c.log.bulk))
}

// NewCountedSets returns the flag sets of a test, loaded from the flag file, and the function that gives the flag set
// they serve: a [Counted] with series for the held flags. Every lookup serves the same one, so the test reads what the
// requests counted. The function answers nil before the first lookup.
func NewCountedSets(tb testing.TB, flagFile string, held ...string) (func() *Counted, *FlagSets) {
	tb.Helper()

	cfg := FileConfig(flagFile)

	var (
		made *Counted
		mu   sync.Mutex
	)

	sets := NewDefault(tb, &cfg).WithWrap(func(engine Engine) service.FlagSet {
		mu.Lock()
		defer mu.Unlock()

		if made == nil {
			made = NewCounted(engine, held...)
		}

		return made
	})

	return func() *Counted {
		mu.Lock()
		defer mu.Unlock()

		return made
	}, sets
}
