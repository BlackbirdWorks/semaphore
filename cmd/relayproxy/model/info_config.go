package model

import "time"

// ConfigInfo is what /info says about the config v2 runtime. It never holds an API key, an admin key, a secret or the
// bytes of an object.
type ConfigInfo struct {
	// Reader is the outcome of the last manifest read by the manifest reader; absent before any read.
	Reader *ReaderInfo `json:"reader,omitempty"`
	// EventAccelerator is the state of the event accelerator of the manifest reader (S3 notifications through SQS); absent
	// when the file does not configure it. A queue that is down shows here and never makes the relay not ready.
	EventAccelerator *EventAcceleratorInfo `json:"eventAccelerator,omitempty"`
	// LastRejected is the most recent rejected round, kept until a later applied round supersedes it; absent then.
	LastRejected *ReloadInfo `json:"lastRejected,omitempty"`
	// Reloads counts the rounds by outcome: applied, rejected, ignored.
	Reloads map[string]uint64 `json:"reloads"`
	// Staleness says how long ago the held configuration was last confirmed by the control plane.
	Staleness StalenessInfo `json:"staleness"`
	// LastReload is the most recent round of any outcome.
	LastReload ReloadInfo `json:"lastReload"`
	// LastApplied is the most recent applied round.
	LastApplied ReloadInfo `json:"lastApplied"`
	// FlagSets are the flag sets by name.
	FlagSets []FlagSetInfo `json:"flagSets"`
	// Objects are the source objects by name.
	Objects []ObjectInfo `json:"objects"`
	// SegmentStores are the connections that can serve dynamic segments, with their state; left out when the file has
	// none.
	SegmentStores []SegmentStoreInfo `json:"segmentStores,omitempty"`
	// SegmentBindings is what the flag sets share of the dynamic segments; left out when none is served.
	SegmentBindings *SegmentBindingsInfo `json:"segmentBindings,omitempty"`
	// UnknownFields reports unknown fields noticed in control-plane documents, by kind; absent when zero.
	UnknownFields []UnknownFieldsInfo `json:"unknownFields,omitempty"`
	// Withdrawn lists the flag sets removed by the publisher.
	Withdrawn []WithdrawnInfo `json:"withdrawn"`
	// PendingRestart names the settings that changed and need a restart.
	PendingRestart []string `json:"pendingRestart"`
	// Public says which flag sets serve the requests without an API key: the flag sets published without a key.
	Public PublicInfo `json:"public"`
	// State says how the state directory is doing.
	State StateInfo `json:"state"`
	// DisabledAdminKeys counts the admin keys that are not accepted because a flag set publishes the same key.
	DisabledAdminKeys int `json:"disabledAdminKeys"`
	// Generation is the applied manifest generation, Snapshot the local swap counter.
	Generation uint64 `json:"generation"`
	Snapshot   uint64 `json:"snapshot"`
}

// ReloadInfo is the result of one round.
//
// The free text of a round (the detail) is not served: it can quote the content of an object. The code is a closed
// reason; the detail is in the logs.
type ReloadInfo struct {
	// At is when the round ended; absent before the first round.
	At         *time.Time `json:"at,omitempty"`
	Outcome    string     `json:"outcome"`
	Code       string     `json:"code"`
	Generation uint64     `json:"generation"`
}

// StalenessInfo is the age of the configuration.
type StalenessInfo struct {
	// LastConfirmed is the last poll that confirmed the held manifest, absent when there was none.
	LastConfirmed *time.Time `json:"lastConfirmed,omitempty"`
	// LastSuccessfulReload is the last applied round, absent when there was none.
	LastSuccessfulReload *time.Time `json:"lastSuccessfulReload,omitempty"`
	// AgeSeconds is the time since LastConfirmed, 0 when there was none.
	AgeSeconds float64 `json:"ageSeconds"`
}

// WithdrawnInfo is a flag set removed by the publisher.
type WithdrawnInfo struct {
	Name       string `json:"name"`
	Generation uint64 `json:"generation"`
}

// PublicInfo is the status of the public namespace: the flag sets published without an API key, merged. Present
// says that a request without a key is served.
type PublicInfo struct {
	// Sets are the names of the flag sets, sorted.
	Sets    []string `json:"sets"`
	Flags   int      `json:"flags"`
	Present bool     `json:"present"`
}

// EventAcceleratorInfo is the state of the event accelerator. It holds no queue address and no error text.
type EventAcceleratorInfo struct {
	// LastMessage is when the last notification that named the manifest was read; absent when there was none.
	LastMessage *time.Time `json:"lastMessage,omitempty"`
	// State is starting, listening (the queue answers), unreachable (it does not: the polling goes on as it is) or
	// stopped.
	State string `json:"state"`
	// Messages counts the messages of the queue by result: matched, skipped, malformed.
	Messages map[string]uint64 `json:"messages"`
	// Polls counts the requests of a poll by result: requested (the reader was asked), unneeded (it had read that
	// manifest already).
	Polls map[string]uint64 `json:"polls"`
	// ReceiveErrors counts the receives that failed.
	ReceiveErrors uint64 `json:"receiveErrors"`
	// MinIntervalSeconds is the window of a burst of notifications, and the shortest time between two requests.
	MinIntervalSeconds float64 `json:"minIntervalSeconds"`
}
