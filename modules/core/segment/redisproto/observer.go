package redisproto

import (
	"sync/atomic"
	"time"
)

// Observation describes one call of Contains. It holds counts only, never an id or a key.
type Observation struct {
	// Lookups is the number of lookups of the call.
	Lookups int
	// Answered is the number of lookups set to Member or NotMember.
	Answered int
	// Oversized is the number of lookups left Unknown because the id is longer than MaxIDBytes.
	Oversized int
	// Unknown is the number of lookups left Unknown (a failure, an unconfigured segment, a missing key).
	Unknown int
	// RoundTrips is the number of pipelines the call sent: 0 when nothing was sent, 1 usually, 2 when the store
	// answered NOSCRIPT and the script was sent again with its text.
	RoundTrips int
	// ConsistentWindow is the number of requests of the call that read consistently only because a followed version of a
	// segment changed lately (the DynamoDB provider; zero elsewhere).
	ConsistentWindow int
	// AcceleratedRoundTrips is the part of RoundTrips that went to the DAX client (the DynamoDB provider; zero elsewhere).
	AcceleratedRoundTrips int
	// AcceleratorBypassed is the number of lookups that read the table although a DAX client exists, because their
	// segment was in its consistent window (the DynamoDB provider; zero elsewhere).
	AcceleratorBypassed int
	// Duration is the time of the call, read from the clock package.
	Duration time.Duration
	// Failure is the class of the failure, ClassNone when the call returned no error.
	Failure Class
}

// Observer receives one Observation per call of Contains that reached the provider: a call with no lookup and a
// call after Shutdown return before it and are not observed. It is called on the goroutine of the caller, so it
// must be fast and safe for concurrent use. The relay proxy wires its metrics through it.
type Observer interface {
	Observe(Observation)
}

// Stats is a snapshot of the counters of [Counters].
type Stats struct {
	// Failures counts the calls that failed by class: the store failures. A cancelled call is not among them.
	Failures map[string]uint64
	Calls    uint64
	// Canceled is the number of calls that ended because the caller left (see [ClassCanceled]).
	Canceled uint64
	Lookups  uint64
	Answered uint64
	Unknown  uint64
	// Oversized is the number of lookups left Unknown because the id was too long.
	Oversized  uint64
	RoundTrips uint64
	// AcceleratedRoundTrips is the part of RoundTrips that went to the DAX client.
	AcceleratedRoundTrips uint64
	// AcceleratorBypassed is the number of lookups that read the table although a DAX client exists.
	AcceleratorBypassed uint64
	// ConsistentWindow is the number of requests that read consistently because a followed version changed lately.
	ConsistentWindow uint64
	Duration         time.Duration
}

// Counters is an [Observer] that counts with atomics. The zero value is ready to use.
type Counters struct {
	calls, lookups, answered, unknown, oversized, roundTrips, canceled, window atomic.Uint64
	accelTrips, bypassed                                                       atomic.Uint64
	duration                                                                   atomic.Int64
	failures                                                                   [numClasses]atomic.Uint64
}

// Observe implements [Observer].
func (c *Counters) Observe(obs Observation) {
	c.calls.Add(1)
	c.lookups.Add(uint64(max(obs.Lookups, 0)))
	c.answered.Add(uint64(max(obs.Answered, 0)))
	c.unknown.Add(uint64(max(obs.Unknown, 0)))
	c.oversized.Add(uint64(max(obs.Oversized, 0)))
	c.roundTrips.Add(uint64(max(obs.RoundTrips, 0)))
	c.window.Add(uint64(max(obs.ConsistentWindow, 0)))
	c.accelTrips.Add(uint64(max(obs.AcceleratedRoundTrips, 0)))
	c.bypassed.Add(uint64(max(obs.AcceleratorBypassed, 0)))
	c.duration.Add(int64(max(obs.Duration, 0)))

	switch {
	case obs.Failure == ClassCanceled:
		c.canceled.Add(1)
	case obs.Failure > ClassNone && obs.Failure < numClasses:
		c.failures[obs.Failure].Add(1)
	}
}

// Snapshot returns the current counts.
func (c *Counters) Snapshot() Stats {
	stats := Stats{
		Calls:                 c.calls.Load(),
		Canceled:              c.canceled.Load(),
		Lookups:               c.lookups.Load(),
		Answered:              c.answered.Load(),
		Unknown:               c.unknown.Load(),
		Oversized:             c.oversized.Load(),
		RoundTrips:            c.roundTrips.Load(),
		ConsistentWindow:      c.window.Load(),
		AcceleratedRoundTrips: c.accelTrips.Load(),
		AcceleratorBypassed:   c.bypassed.Load(),
		Duration:              time.Duration(c.duration.Load()),
		Failures:              make(map[string]uint64),
	}

	for _, class := range Classes() {
		if class == ClassCanceled {
			continue
		}

		if n := c.failures[class].Load(); n > 0 {
			stats.Failures[class.String()] = n
		}
	}

	return stats
}
