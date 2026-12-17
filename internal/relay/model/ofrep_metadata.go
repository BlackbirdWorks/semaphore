package model

import (
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

var errUnknownSegmentStatus = errors.New("unknown segment status")

// The metadata member of an OFREP evaluation result holds one of two dynamic values: a *[RelayMetadata] for a flag that
// has no metadata of its own (the common case), or the map[string]any of a flag that has (shared and read-only, or a
// copy with the keys of the relay added). The member is an any, not an interface of this package: the stock encoder
// finds the encoder of a plain map in its cache without an allocation, and a named map type costs it one.
//
// Both encode as one JSON object with the keys in ascending order, so a result has the same bytes whichever it holds.

// RelayMetadata is the metadata of a result of a flag that has no metadata of its own: only the keys that the relay
// itself knows. The fields are declared in the ascending order of their JSON keys, the order in which a map of the same
// keys is written, and a field is left out exactly when the map would not hold the key.
type RelayMetadata struct {
	// EvaluatedRuleName is the name of the rule that gave the answer.
	EvaluatedRuleName string `json:"evaluatedRuleName,omitzero"`
	// LegacyCacheable is the legacy key "gofeatureflag_cacheable", sent with every cacheable answer.
	LegacyCacheable bool `json:"gofeatureflag_cacheable,omitzero"` //nolint:tagliatelle // client wire name
	// Cacheable is the key "semaphore_cacheable".
	Cacheable bool `json:"semaphore_cacheable,omitzero"` //nolint:tagliatelle // client wire name
	// DefaultRule is the key "semaphore_defaultRule": the default rule answered after the targeting rules of the flag were
	// evaluated and none matched.
	DefaultRule bool `json:"semaphore_defaultRule,omitzero"` //nolint:tagliatelle // client wire name
	// SegmentStatus is the key "semaphore_segmentStatus": STALE, NOT_CONFIGURED or STORE_ERROR. It is a number that
	// writes its name, which keeps the struct free of a second string.
	SegmentStatus SegmentStatus `json:"semaphore_segmentStatus,omitzero"` //nolint:tagliatelle // client wire name
}

// Empty reports whether no key is set.
func (m RelayMetadata) Empty() bool { return m == RelayMetadata{} }

// writeTo writes the keys that are set as a JSON object, in the order of the fields (ascending), as tokens.
func (m *RelayMetadata) writeTo(w *flagstate.ObjectWriter) error {
	inner := flagstate.NewObjectWriter(w.Encoder())

	if m.EvaluatedRuleName != "" {
		inner.Key("evaluatedRuleName")
		inner.String(m.EvaluatedRuleName)
	}

	if m.LegacyCacheable {
		inner.Key("gofeatureflag_cacheable")
		inner.Bool(true)
	}

	if m.Cacheable {
		inner.Key("semaphore_cacheable")
		inner.Bool(true)
	}

	if m.DefaultRule {
		inner.Key("semaphore_defaultRule")
		inner.Bool(true)
	}

	if m.SegmentStatus != SegmentStatusNone {
		name, err := m.SegmentStatus.wireName()
		if err != nil {
			return err
		}

		inner.Key("semaphore_segmentStatus")
		inner.String(name)
	}

	err := inner.End()
	if err != nil {
		return fmt.Errorf("encoding the metadata of a result: %w", err)
	}

	return nil
}

// SegmentStatus is the health of the segment lookups of an answer, for the keys of [RelayMetadata].
type SegmentStatus uint8

// The statuses that an answer reports; the zero value reports none.
const (
	SegmentStatusNone SegmentStatus = iota
	SegmentStatusStale
	SegmentStatusNotConfigured
	SegmentStatusStoreError
)

// MarshalText gives the name of the status, as the map of an answer holds it.
func (s SegmentStatus) MarshalText() ([]byte, error) {
	name, err := s.wireName()
	if err != nil {
		return nil, err
	}

	return []byte(name), nil
}

func (s SegmentStatus) wireName() (string, error) {
	switch s {
	case SegmentStatusStale:
		return "STALE", nil
	case SegmentStatusNotConfigured:
		return "NOT_CONFIGURED", nil
	case SegmentStatusStoreError:
		return "STORE_ERROR", nil
	case SegmentStatusNone:
		return "", nil
	}

	return "", fmt.Errorf("%w: %d", errUnknownSegmentStatus, uint8(s))
}
